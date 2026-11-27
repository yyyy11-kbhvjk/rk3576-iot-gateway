#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "common/ThreadSafeQueue.h"
#include "database/Database.h"
#include "mqtt/MqttClient.h"
#include "outbox/OutboxWorker.h"

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;
using Nanoseconds = std::chrono::nanoseconds;
using Queue = ThreadSafeQueue<Telemetry>;
using InsertResult = Database::InsertResult;

volatile std::sig_atomic_t running = 1;

void handle_signal(int)
{
    running = 0;
}

int main()
{
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    constexpr std::size_t QUEUE_CAPACITY = 128;
    constexpr std::size_t BATCH_SIZE = 20;
    constexpr auto BATCH_WAIT =
        std::chrono::milliseconds(100);

    Queue queue(QUEUE_CAPACITY);

    // 跨线程共享的状态
    std::atomic<bool> database_error{false};
    std::atomic<std::uint64_t> saved_count{0};
    std::atomic<std::uint64_t> duplicate_count{0};

    // MQTT主线程负责修改
    std::uint64_t queued_count = 0;
    std::uint64_t rejected_count = 0;
    std::uint64_t parse_error_count = 0;
    std::uint64_t legacy_count = 0;
    std::uint64_t enqueue_attempts = 0;

    Nanoseconds enqueue_wait_total{0};
    Nanoseconds enqueue_wait_max{0};

    bool enqueue_error = false;

    // DB工作线程负责修改
    // 主线程仅在join()之后读取
    std::uint64_t committed_batches = 0;
    std::uint64_t failed_batches = 0;
    std::uint64_t id_conflicts = 0;
    std::uint64_t db_write_errors = 0;

    std::size_t max_batch_size = 0;

    Nanoseconds db_operation_total{0};
    Nanoseconds db_operation_max{0};
    Nanoseconds db_commit_total{0};
    Nanoseconds db_commit_max{0};

    bool has_committed_data = false;
    Clock::time_point first_transaction_begin{};
    Clock::time_point last_transaction_end{};

    const char* db_env =
        std::getenv("RK3576_GATEWAY_DB");

    std::string db_path =
        (db_env && *db_env)
            ? db_env
            : "gateway/data/telemetry.db";

    // 用promise/future同步DB初始化结果
    std::promise<bool> database_ready;
    auto ready_future = database_ready.get_future();

    // ======================================
    // 数据库工作线程
    // ======================================
    std::thread db_worker([&] {
        Database database;

        bool opened = database.open(db_path);
        database_ready.set_value(opened);

        if (!opened) {
            database_error.store(true);
            return;
        }

        std::cout
            << "[DB线程] 幂等批量模式已启动"
            << "，最大批次=" << BATCH_SIZE
            << "，收集等待="
            << BATCH_WAIT.count() << "ms\n";

        std::vector<Telemetry> batch;
        batch.reserve(BATCH_SIZE);

        Telemetry telemetry{};

        while (queue.pop(telemetry)) {
            batch.clear();
            batch.push_back(std::move(telemetry));

            // 从第一条开始计时，不因新消息重置
            auto deadline =
                Clock::now() + BATCH_WAIT;

            while (batch.size() < BATCH_SIZE) {
                auto result =
                    queue.pop_until(telemetry, deadline);

                if (result != Queue::PopResult::Ok) {
                    break;
                }

                batch.push_back(std::move(telemetry));
            }

            auto transaction_begin = Clock::now();

            std::uint64_t pending_inserted = 0;
            std::uint64_t pending_duplicates = 0;

            Nanoseconds current_operation_total{0};
            Nanoseconds current_operation_max{0};
            Nanoseconds current_commit_time{0};

            bool success = database.beginTransaction();

            if (!success) {
                ++db_write_errors;
            }

            if (success) {
                for (const auto& item : batch) {
                    auto begin = Clock::now();

                    InsertResult result =
                        database.insertWithOutbox(item);

                    auto end = Clock::now();

                    auto elapsed =
                        std::chrono::duration_cast<Nanoseconds>(
                            end - begin
                        );

                    if (result == InsertResult::Inserted) {
                        ++pending_inserted;

                    } else if (
                        result == InsertResult::Duplicate) {

                        ++pending_duplicates;

                    } else if (
                        result == InsertResult::Conflict) {

                        ++id_conflicts;
                        // 业务冲突不视为数据库故障

                        std::cerr
                            << "[DB线程] 消息ID内容冲突："
                            << "device=" << item.device
                            << ", msg_id=" << item.msg_id
                            << '\n';

                        // 跳过冲突数据，继续处理本批其他消息

                    } else {
                        ++db_write_errors;
                        success = false;

                        std::cerr
                            << "[DB线程] SQLite写入失败\n";

                        break;
                    }

                    current_operation_total += elapsed;

                    current_operation_max =
                        std::max(
                            current_operation_max,
                            elapsed
                        );
                }
            }

            // 只有整批处理无异常，才尝试COMMIT
            if (success) {
                auto commit_begin = Clock::now();

                success = database.commitTransaction();

                auto commit_end = Clock::now();

                current_commit_time =
                    std::chrono::duration_cast<Nanoseconds>(
                        commit_end - commit_begin
                    );

                if (!success) {
                    ++db_write_errors;
                }
            }

            if (!success) {
                ++failed_batches;

                // 撤销本批已经完成的INSERT
                database.rollbackTransaction();

                database_error.store(true);
                queue.close();

                std::cerr
                    << "[DB线程] 本批事务失败，"
                    << "已停止正常处理\n";

                break;
            }

            auto transaction_end = Clock::now();

            // 必须在COMMIT成功后更新统计
            auto total_saved =
                saved_count.fetch_add(pending_inserted)
                + pending_inserted;

            auto total_duplicates =
                duplicate_count.fetch_add(pending_duplicates)
                + pending_duplicates;

            ++committed_batches;

            max_batch_size =
                std::max(max_batch_size, batch.size());

            db_operation_total += current_operation_total;

            db_operation_max =
                std::max(
                    db_operation_max,
                    current_operation_max
                );

            db_commit_total += current_commit_time;

            db_commit_max =
                std::max(
                    db_commit_max,
                    current_commit_time
                );

            if (!has_committed_data) {
                first_transaction_begin =
                    transaction_begin;

                has_committed_data = true;
            }

            last_transaction_end = transaction_end;

            // 首批、有重复消息或者每100条打印一次
            if (committed_batches == 1 ||
                pending_duplicates > 0 ||
                total_saved % 100 == 0) {

                std::cout
                    << "[DB批量提交] 本批="
                    << batch.size()
                    << "，新增=" << pending_inserted
                    << "，重复=" << pending_duplicates
                    << "，累计新增=" << total_saved
                    << "，累计重复="
                    << total_duplicates
                    << '\n';
            }
        }

        database.close();

        std::cout << "[DB线程] 已退出\n";
    });

    // 等待DB线程完成初始化
    if (!ready_future.get()) {
        queue.close();
        db_worker.join();

        std::cerr
            << "数据库初始化失败，网关退出\n";

        return 1;
    }

    std::cout
        << "数据库初始化完成："
        << db_path << '\n';

    // MQTT客户端仍由主线程管理
    MqttClient mqtt(
        "rk3576-gateway-v2",
        "127.0.0.1",
        1883,
        "rk3576/modbus/group-1"
    );

    // ======================================
    // MQTT消息回调
    // ======================================
    auto message_handler =
        [&](const std::string& payload)
    {
        if (database_error.load() || enqueue_error) {
            ++rejected_count;

            std::cerr
                << "[MQTT线程] 存储链路异常，"
                << "拒绝继续入队\n";

            return;
        }

        try {
            json data = json::parse(payload);

            const json& values = data.at("values");

            // 兼容旧格式：不带msg_id
            std::string msg_id;

            if (data.contains("msg_id")) {
                if (!data.at("msg_id").is_string()) {
                    throw std::invalid_argument(
                        "msg_id必须是字符串"
                    );
                }

                msg_id =
                    data.at("msg_id").get<std::string>();

                if (msg_id.empty() ||
                    msg_id.size() > 128) {

                    throw std::invalid_argument(
                        "msg_id不能为空且最多128字节"
                    );
                }
            }

            bool is_legacy = msg_id.empty();

            // Neuron没有提供msg_id时，按采集批次生成稳定标识。
            // 约定：同一设备、采集组、时间戳对应一次采集。
            if (is_legacy) {
                const std::string group_name =
                    data.at("group").get<std::string>();

                const std::int64_t source_ts_ms =
                    data.at("timestamp").get<std::int64_t>();

                msg_id =
                    "neuron-ts:v1:" +
                    std::to_string(group_name.size()) + ":" +
                    group_name + ":" +
                    std::to_string(source_ts_ms);
            }

            Telemetry telemetry{
                data.at("timestamp")
                    .get<std::int64_t>(),

                data.at("node")
                    .get<std::string>(),

                data.at("group")
                    .get<std::string>(),

                values.at("temp_raw").get<int>()
                    / 10.0,

                values.at("humidity_raw").get<int>()
                    / 10.0,

                values.at("switch_state").get<int>(),

                values.at("device_counter").get<int>(),

                std::move(msg_id)
            };

            auto begin = Clock::now();

            auto result = queue.try_push_for(
                std::move(telemetry),
                std::chrono::milliseconds(10)
            );

            auto end = Clock::now();

            auto elapsed =
                std::chrono::duration_cast<Nanoseconds>(
                    end - begin
                );

            ++enqueue_attempts;
            enqueue_wait_total += elapsed;

            enqueue_wait_max =
                std::max(enqueue_wait_max, elapsed);

            if (result == Queue::PushResult::Ok) {
                ++queued_count;

                if (is_legacy) {
                    ++legacy_count;
                }

                return;
            }

            ++rejected_count;
            enqueue_error = true;

            if (result == Queue::PushResult::Timeout) {
                std::cerr
                    << "[MQTT线程] 队列已满，入队超时\n";
            } else {
                std::cerr
                    << "[MQTT线程] 队列已关闭\n";
            }

        } catch (const std::exception& e) {
            ++parse_error_count;

            std::cerr
                << "[MQTT线程] 消息格式错误："
                << e.what() << '\n';
        }
    };

    if (!mqtt.start(message_handler)) {
        std::cerr << "MQTT启动失败\n";

        queue.close();
        db_worker.join();

        return 1;
    }


    // 启动可靠转发线程，使用独立SQLite和MQTT连接
    OutboxWorker outbox_worker(db_path);

    if (!outbox_worker.start()) {
        std::cerr
            << "[主线程] OutboxWorker初始化失败\n";

        mqtt.stop();
        queue.close();
        db_worker.join();
        return 1;
    }

    std::cout
        << "[主线程] OutboxWorker已启动\n";

    std::cout
        << "RK3576工业网关启动"
        << "：幂等批量事务模式\n"
        << "队列容量：" << QUEUE_CAPACITY << '\n'
        << "最大批次：" << BATCH_SIZE << '\n'
        << "批次收集等待："
        << BATCH_WAIT.count() << "ms\n";

    int exit_code = 0;

    // MQTT主线程负责驱动网络事件循环
    while (running &&
           !database_error.load() &&
           !enqueue_error) {

        if (!mqtt.poll()) {
            if (running) {
                exit_code = 1;
            }

            break;
        }
    }

    // 先停止MQTT接收
    mqtt.stop();

    // 关闭队列，通知DB线程排空剩余数据
    queue.close();

    db_worker.join();

    // 数据库最后一批事务完成后再停止可靠转发线程。
    // 未确认任务仍保存在SQLite，下次启动恢复。
    outbox_worker.stop();

    std::cout
        << "[主线程] OutboxWorker已停止\n";

    if (database_error.load() || enqueue_error) {
        exit_code = 1;
    }

    // ======================================
    // 运行统计
    // ======================================
    const auto stored = saved_count.load();
    const auto duplicates = duplicate_count.load();

    auto to_ms = [](Nanoseconds duration) {
        return std::chrono::duration<double, std::milli>(
            duration
        ).count();
    };

    double avg_enqueue_ms =
        enqueue_attempts == 0
            ? 0.0
            : to_ms(enqueue_wait_total)
              / enqueue_attempts;

    std::uint64_t successful_operations =
        stored + duplicates;

    double avg_db_operation_ms =
        successful_operations == 0
            ? 0.0
            : to_ms(db_operation_total)
              / successful_operations;

    double avg_commit_ms =
        committed_batches == 0
            ? 0.0
            : to_ms(db_commit_total)
              / committed_batches;

    double avg_batch_size =
        committed_batches == 0
            ? 0.0
            : static_cast<double>(
                successful_operations
              ) / committed_batches;

    double window_s =
        has_committed_data
            ? std::chrono::duration<double>(
                last_transaction_end
                - first_transaction_begin
              ).count()
            : 0.0;

    double write_rate =
        window_s > 0.0
            ? stored / window_s
            : 0.0;

    std::cout
        << std::fixed << std::setprecision(3);

    std::cout
        << "\n========== 网关运行统计 ==========\n"
        << "成功入队：" << queued_count << '\n'
        << "成功存储（新增）：" << stored << '\n'
        << "重复消息：" << duplicates << '\n'
        << "消息内容冲突：" << id_conflicts << '\n'
        << "数据库写入错误：" << db_write_errors << '\n'
        << "失败批次数：" << failed_batches << '\n'
        << "旧格式入队：" << legacy_count << '\n'
        << "入队拒绝：" << rejected_count << '\n'
        << "解析失败：" << parse_error_count << '\n'
        << "队列容量：" << queue.capacity() << '\n'
        << "队列峰值：" << queue.peak_size() << '\n'
        << "队列剩余：" << queue.size() << '\n'
        << "平均入队耗时："
        << avg_enqueue_ms << " ms\n"
        << "最大入队耗时："
        << to_ms(enqueue_wait_max) << " ms\n"
        << "提交批次数：" << committed_batches << '\n'
        << "平均批次大小：" << avg_batch_size << '\n'
        << "最大实际批次：" << max_batch_size << '\n'
        << "平均单条DB操作耗时："
        << avg_db_operation_ms << " ms\n"
        << "最大单条DB操作耗时："
        << to_ms(db_operation_max) << " ms\n"
        << "平均每批COMMIT耗时："
        << avg_commit_ms << " ms\n"
        << "最大每批COMMIT耗时："
        << to_ms(db_commit_max) << " ms\n"
        << "首批开始至末批完成："
        << window_s << " s\n"
        << "窗口平均新增存储速率："
        << write_rate << " 条/秒\n"
        << "退出码：" << exit_code << '\n'
        << "==================================\n";

    return exit_code;
}
