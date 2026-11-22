#include "OutboxWorker.h"
#include "../mqtt/MosquittoRuntime.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <utility>

#include <sqlite3.h>
#include <mosquitto.h>
#include <nlohmann/json.hpp>


namespace {

#ifdef OUTBOX_RECONNECT_LAB
constexpr int kBrokerPort = 18883;
#else
constexpr int kBrokerPort = 1883;
#endif


#ifdef OUTBOX_RETRY_LAB
constexpr const char* kTelemetryTopic =
    "rk3576/upstream/telemetry/retry-lab";
constexpr const char* kAckTopic =
    "rk3576/upstream/ack/retry-lab";
#else
constexpr const char* kTelemetryTopic =
    "rk3576/upstream/telemetry";
constexpr const char* kAckTopic =
    "rk3576/upstream/ack";
#endif


struct MqttProbeState {
    bool ack_subscribed = false;
    sqlite3* db = nullptr;
    std::string expected_event_id;
    bool ack_received = false;
    int retry_count = 0;
    std::chrono::steady_clock::time_point next_retry_at{};
};

void on_disconnect(
    mosquitto*, void* userdata, int rc)
{
    auto* state =
        static_cast<MqttProbeState*>(userdata);

    state->ack_subscribed = false;

    if (rc != 0) {
        std::cout
            << "[OutboxWorker] MQTT连接已断开，rc="
            << rc << '\n';
    }
}

void on_connect(
    mosquitto* client, void*, int rc)
{
    if (rc != 0) {
        std::cerr
            << "[OutboxWorker] MQTT连接被拒绝："
            << rc << '\n';
        return;
    }

    std::cout
        << "[OutboxWorker] MQTT连接成功\n";

    int sub_rc = mosquitto_subscribe(
        client,
        nullptr,
        kAckTopic,
        1
    );

    if (sub_rc != MOSQ_ERR_SUCCESS) {
        std::cerr
            << "[OutboxWorker] ACK订阅请求失败\n";
    }
}

void on_subscribe(
    mosquitto*, void* userdata,
    int, int count, const int* qos)
{
    auto* state =
        static_cast<MqttProbeState*>(userdata);

    if (count > 0 && qos &&
        qos[0] != 0x80) {
        state->ack_subscribed = true;

        std::cout
            << "[OutboxWorker] ACK订阅确认成功（SUBACK）\n";

        if (!state->expected_event_id.empty()) {
            state->next_retry_at =
                std::chrono::steady_clock::now();
        }
    }
}



// 收到应用层ACK后，更新本地Outbox
bool mark_business_ack(
    sqlite3* db,
    const std::string& event_id)
{
    const char* sql =
        "UPDATE outbox "
        "SET status='ACKED' "
        "WHERE event_id=? "
        "AND status='PENDING' "
        "AND attempts>0;";

    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db, sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << "[OutboxWorker] ACK SQL预编译失败\n";
        return false;
    }

    rc = sqlite3_bind_text(
        stmt, 1, event_id.c_str(),
        -1, SQLITE_TRANSIENT
    );

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(stmt);
    }

    bool success =
        rc == SQLITE_DONE &&
        sqlite3_changes(db) == 1;

    if (rc != SQLITE_DONE) {
        std::cerr
            << "[OutboxWorker] ACK数据库更新失败："
            << sqlite3_errmsg(db) << '\n';
    }

    sqlite3_finalize(stmt);
    return success;
}

// MQTT应用层ACK消息回调
void on_message(
    mosquitto*,
    void* userdata,
    const mosquitto_message* message)
{
    auto* state =
        static_cast<MqttProbeState*>(userdata);

    if (!message ||
        !message->topic ||
        !message->payload ||
        message->payloadlen <= 0 ||
        message->payloadlen > 4096) {
        return;
    }

    if (std::string(message->topic) !=
        kAckTopic) {
        return;
    }

    try {
        std::string raw(
            static_cast<const char*>(message->payload),
            static_cast<std::size_t>(
                message->payloadlen
            )
        );

        auto ack = nlohmann::json::parse(raw);

        if (!ack.is_object() ||
            !ack.contains("event_id") ||
            !ack.contains("status") ||
            !ack["event_id"].is_string() ||
            !ack["status"].is_string()) {
            std::cerr
                << "[OutboxWorker] ACK格式错误\n";
            return;
        }

        std::string event_id =
            ack["event_id"].get<std::string>();

        std::string status =
            ack["status"].get<std::string>();

        if (status != "ACKED" ||
            event_id != state->expected_event_id) {
            std::cout
                << "[OutboxWorker] 忽略不匹配的ACK\n";
            return;
        }

        std::cout
            << "[OutboxWorker] 收到业务ACK："
            << event_id << '\n';

        if (mark_business_ack(
                state->db, event_id)) {

            state->ack_received = true;
            state->expected_event_id.clear();
            state->retry_count = 0;

            std::cout
                << "[OutboxWorker] 已更新为ACKED："
                << event_id << '\n';
        } else {
            std::cerr
                << "[OutboxWorker] ACK更新失败或状态已变化\n";
        }

    } catch (const std::exception& e) {
        std::cerr
            << "[OutboxWorker] ACK解析失败："
            << e.what() << '\n';
    }
}

// 收到Broker的QoS1 PUBACK时执行
void on_publish(
    mosquitto*, void*, int mid)
{
    std::cout
        << "[OutboxWorker] Broker PUBACK, mid="
        << mid << '\n';
}

// 实验阶段：每次启动只尝试发送一条PENDING任务
bool publish_one_pending(
    sqlite3* db,
    mosquitto* client,
    MqttProbeState& state,
    const std::string& required_id = {})
{
    const char* select_sql =
        "SELECT id, event_id, payload "
        "FROM outbox "
        "WHERE status='PENDING' "
        "AND (?1='' OR event_id=?1) "
        "ORDER BY id LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db, select_sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr << "[OutboxWorker] 查询准备失败\n";
        return false;
    }

    rc = sqlite3_bind_text(
        stmt, 1, required_id.c_str(),
        -1, SQLITE_TRANSIENT
    );

    if (rc != SQLITE_OK) {
        sqlite3_finalize(stmt);
        return false;
    }

    rc = sqlite3_step(stmt);

    if (rc == SQLITE_DONE) {
        sqlite3_finalize(stmt);
        if (!required_id.empty()) {
            state.expected_event_id.clear();
            state.retry_count = 0;
            state.ack_received = true;
        } else {
            std::cout
                << "[OutboxWorker] 没有待发送任务\n";
        }
        return true;
    }

    if (rc != SQLITE_ROW) {
        sqlite3_finalize(stmt);
        return false;
    }

    sqlite3_int64 id =
        sqlite3_column_int64(stmt, 0);

    const auto* event_text =
        sqlite3_column_text(stmt, 1);

    const auto* payload_text =
        sqlite3_column_text(stmt, 2);

    int payload_size =
        sqlite3_column_bytes(stmt, 2);

    if (!event_text || !payload_text ||
        payload_size <= 0) {
        sqlite3_finalize(stmt);
        return false;
    }

    std::string event_id(
        reinterpret_cast<const char*>(event_text)
    );

    std::string payload(
        reinterpret_cast<const char*>(payload_text),
        static_cast<std::size_t>(payload_size)
    );

    sqlite3_finalize(stmt);

    // 先持久化尝试次数，再尝试发布
    const char* update_sql =
        "UPDATE outbox "
        "SET attempts=attempts+1 "
        "WHERE id=? AND status='PENDING';";

    rc = sqlite3_prepare_v2(
        db, update_sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        return false;
    }

    rc = sqlite3_bind_int64(stmt, 1, id);

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(stmt);
    }

    bool updated =
        rc == SQLITE_DONE &&
        sqlite3_changes(db) == 1;

    sqlite3_finalize(stmt);

    if (!updated) {
        std::cerr
            << "[OutboxWorker] 更新尝试次数失败\n";
        return false;
    }

    // 使用独立实验主题，暂不触发正式上游服务
    constexpr const char* topic =
        kTelemetryTopic;

    // 仅处理本次实际发送任务的业务ACK
    state.expected_event_id = event_id;

    int exponent = std::min(state.retry_count, 4);
    int seconds = std::min(30, 3 * (1 << exponent));

    state.next_retry_at =
        std::chrono::steady_clock::now()
        + std::chrono::seconds(seconds);

    std::cout
        << "[OutboxWorker] ACK等待期限："
        << seconds << "秒\n";

    int mid = -1;

    rc = mosquitto_publish(
        client,
        &mid,
        topic,
        static_cast<int>(payload.size()),
        payload.data(),
        1,
        false
    );

    if (rc != MOSQ_ERR_SUCCESS) {
        std::cerr
            << "[OutboxWorker] MQTT发布失败："
            << mosquitto_strerror(rc) << '\n';
        return false;
    }

    std::cout
        << "[OutboxWorker] 已提交MQTT发布："
        << event_id
        << ", mid=" << mid << '\n';

    return true;
}

} // namespace


OutboxWorker::OutboxWorker(std::string db_path)
    : db_path_(std::move(db_path))
{
}

OutboxWorker::~OutboxWorker()
{
    stop();
}

bool OutboxWorker::start()
{
    if (worker_.joinable()) {
        std::cerr
            << "[OutboxWorker] 线程已经启动\n";
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = false;
    }

    std::promise<bool> ready;
    auto future = ready.get_future();

    try {
        worker_ = std::thread(
            &OutboxWorker::run,
            this,
            std::move(ready)
        );
    } catch (const std::exception& e) {
        std::cerr
            << "[OutboxWorker] 创建线程失败："
            << e.what() << '\n';
        return false;
    }

    // 等待工作线程报告SQLite初始化结果
    bool success = future.get();

    if (!success) {
        stop();
        return false;
    }

    return true;
}

void OutboxWorker::stop()
{
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = true;
    }

    // 唤醒可能正在休眠的工作线程
    cv_.notify_all();

    if (worker_.joinable()) {
        worker_.join();
    }
}

void OutboxWorker::run(std::promise<bool> ready)
{
    sqlite3* db = nullptr;

    // SQLite连接由这个工作线程独立创建和使用
    int rc = sqlite3_open_v2(
        db_path_.c_str(),
        &db,
        SQLITE_OPEN_READWRITE,
        nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << "[OutboxWorker] 打开数据库失败："
            << (db ? sqlite3_errmsg(db) : "unknown")
            << '\n';

        if (db) {
            sqlite3_close(db);
        }

        ready.set_value(false);
        return;
    }

    sqlite3_busy_timeout(db, 3000);

    const char* sql =
        "SELECT COUNT(*) "
        "FROM outbox "
        "WHERE status='PENDING';";

    sqlite3_stmt* stmt = nullptr;

    rc = sqlite3_prepare_v2(
        db, sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << "[OutboxWorker] 查询预编译失败："
            << sqlite3_errmsg(db) << '\n';

        sqlite3_close(db);
        ready.set_value(false);
        return;
    }

    std::cout
        << "[OutboxWorker] SQLite连接成功\n"
        << "[OutboxWorker] 后台线程启动\n";


    const char* task_sql =
        "SELECT id, event_id, attempts, length(payload) "
        "FROM outbox "
        "WHERE status='PENDING' "
        "ORDER BY id LIMIT 1;";

    sqlite3_stmt* task_stmt = nullptr;

    rc = sqlite3_prepare_v2(
        db, task_sql, -1, &task_stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << "[OutboxWorker] 任务查询预编译失败："
            << sqlite3_errmsg(db) << '\n';

        sqlite3_finalize(stmt);
        sqlite3_close(db);
        ready.set_value(false);
        return;
    }


    // SQLite和MQTT资源都由工作线程管理
    auto release_db = [&] {
        sqlite3_finalize(task_stmt);
        sqlite3_finalize(stmt);
        sqlite3_close(db);
    };

    if (!MosquittoRuntime::acquire()) {
        std::cerr
            << "[OutboxWorker] MQTT库初始化失败\n";
        release_db();
        ready.set_value(false);
        return;
    }

    MqttProbeState mqtt_state;
    mqtt_state.db = db;

    mosquitto* mqtt = mosquitto_new(
        "rk3576-outbox-worker-probe",
        true,
        &mqtt_state
    );

    if (!mqtt) {
        std::cerr
            << "[OutboxWorker] MQTT客户端创建失败\n";
        MosquittoRuntime::release();
        release_db();
        ready.set_value(false);
        return;
    }

    mosquitto_connect_callback_set(
        mqtt, on_connect
    );

    mosquitto_disconnect_callback_set(
        mqtt, on_disconnect
    );

    mosquitto_subscribe_callback_set(
        mqtt, on_subscribe
    );

    mosquitto_publish_callback_set(
        mqtt, on_publish
    );

    mosquitto_message_callback_set(
        mqtt, on_message
    );


    int mqtt_rc = mosquitto_connect(
        mqtt, "127.0.0.1", kBrokerPort, 10
    );

    if (mqtt_rc == MOSQ_ERR_SUCCESS) {
        auto deadline =
            std::chrono::steady_clock::now()
            + std::chrono::seconds(3);

        while (!mqtt_state.ack_subscribed &&
               mqtt_rc == MOSQ_ERR_SUCCESS &&
               std::chrono::steady_clock::now()
                   < deadline) {

            mqtt_rc = mosquitto_loop(mqtt, 100, 1);
        }

        if (!mqtt_state.ack_subscribed) {
            std::cerr
                << "[OutboxWorker] 首次ACK订阅失败\n";

            mosquitto_destroy(mqtt);
            MosquittoRuntime::release();
            release_db();
            ready.set_value(false);
            return;
        }

        std::cout
            << "[OutboxWorker] ACK主题订阅成功\n";

    } else {
        // 首次连接失败不是致命错误：
        // 后面的网络循环会进行退避重连
        std::cout
            << "[OutboxWorker] 首次连接失败，"
               "后台等待恢复："
            << mosquitto_strerror(mqtt_rc) << '\n';
    }

    // 表示后台工作线程初始化成功，
    // 不代表MQTT已经在线
    ready.set_value(true);

    // 在线才允许首次发布
    if (mqtt_state.ack_subscribed) {
        if (!publish_one_pending(
                db, mqtt, mqtt_state)) {
            std::cerr
                << "[OutboxWorker] 首次发布失败\n";
        }
    }

    int previous_count = -1;
    auto next_scan = std::chrono::steady_clock::now();

    while (true) {
        auto now = std::chrono::steady_clock::now();

        if (now >= next_scan) {
            next_scan = now + std::chrono::seconds(1);
            // 读取待发送任务数量
            rc = sqlite3_step(stmt);

            if (rc == SQLITE_ROW) {
                int count = sqlite3_column_int(stmt, 0);

                // 只在数量变化时打印，避免刷屏
                if (count != previous_count) {
                    std::cout
                        << "[OutboxWorker] PENDING任务："
                        << count << '\n';


                    previous_count = count;

                    if (count > 0) {
                        int task_rc = sqlite3_step(task_stmt);

                        if (task_rc == SQLITE_ROW) {
                            auto task_id =
                                sqlite3_column_int64(task_stmt, 0);

                            const auto* event_text =
                                sqlite3_column_text(task_stmt, 1);

                            int attempts =
                                sqlite3_column_int(task_stmt, 2);

                            int payload_bytes =
                                sqlite3_column_int(task_stmt, 3);

                            std::cout
                                << "[OutboxWorker] 最早任务ID："
                                << task_id
                                << ", event_id="
                                << (event_text
                                    ? reinterpret_cast<const char*>(
                                          event_text)
                                    : "")
                                << ", attempts="
                                << attempts
                                << ", payload字节数="
                                << payload_bytes
                                << '\n';
                        } else if (task_rc != SQLITE_DONE) {
                            std::cerr
                                << "[OutboxWorker] 读取任务失败："
                                << sqlite3_errmsg(db) << '\n';
                        }

                        sqlite3_reset(task_stmt);
                    }
                }
            } else {
                std::cerr
                    << "[OutboxWorker] 查询失败："
                    << sqlite3_errmsg(db) << '\n';
                break;
            }

            sqlite3_reset(stmt);


            // 空闲时发现新加入的PENDING任务
            if (previous_count > 0 &&
                mqtt_state.ack_subscribed &&
                mqtt_state.expected_event_id.empty() &&
                !mqtt_state.ack_received) {

                std::cout
                    << "[OutboxWorker] 空闲扫描发现待发送任务\n";

                if (!publish_one_pending(
                        db, mqtt, mqtt_state)) {
                    std::cerr
                        << "[OutboxWorker] 空闲任务发布失败\n";
                }
            }
        }

        // 驱动MQTT网络循环
        int loop_rc = mosquitto_loop(
            mqtt, 50, 1
        );

        if (loop_rc != MOSQ_ERR_SUCCESS) {
            std::cerr
                << "[OutboxWorker] MQTT网络循环异常："
                << mosquitto_strerror(loop_rc) << '\n';

            mqtt_state.ack_subscribed = false;

            // 非连接类错误暂不自动重试
            if (loop_rc != MOSQ_ERR_CONN_LOST &&
                loop_rc != MOSQ_ERR_NO_CONN &&
                loop_rc != MOSQ_ERR_ERRNO) {
                break;
            }

            bool restored = false;
            int delay_seconds = 1;

            while (true) {
                std::cout
                    << "[OutboxWorker] 等待重连："
                    << delay_seconds << "秒\n";

                std::unique_lock<std::mutex> lock(mutex_);

                if (cv_.wait_for(
                        lock,
                        std::chrono::seconds(delay_seconds),
                        [this] { return stop_requested_; })) {
                    break;
                }

                lock.unlock();

                int reconnect_rc =
                    mosquitto_reconnect(mqtt);

                if (reconnect_rc == MOSQ_ERR_SUCCESS) {
                    std::cout
                        << "[OutboxWorker] 重连请求成功，"
                        << "等待Broker确认\n";

                    restored = true;
                    break;
                }

                std::cerr
                    << "[OutboxWorker] 重连失败："
                    << mosquitto_strerror(reconnect_rc)
                    << '\n';

                delay_seconds =
                    std::min(delay_seconds * 2, 8);
            }

            if (!restored) {
                break;
            }

            // 返回网络循环，等待CONNACK和SUBACK
            continue;
        }


        // ACK超时后重发同一条任务
        if (mqtt_state.ack_subscribed &&
            !mqtt_state.expected_event_id.empty() &&
            std::chrono::steady_clock::now()
                >= mqtt_state.next_retry_at) {

            std::string retry_id =
                mqtt_state.expected_event_id;

            ++mqtt_state.retry_count;

            mqtt_state.next_retry_at =
                std::chrono::steady_clock::now()
                + std::chrono::seconds(3);

            std::cout
                << "[OutboxWorker] ACK超时，第"
                << mqtt_state.retry_count
                << "次重试：" << retry_id << '\n';

            if (!publish_one_pending(
                    db, mqtt, mqtt_state, retry_id)) {
                std::cerr
                    << "[OutboxWorker] 重试发布失败\n";
            }
        }

        // 收到业务ACK后，由工作线程发送下一条任务
        if (mqtt_state.ack_received) {
            mqtt_state.ack_received = false;

            std::cout
                << "[OutboxWorker] ACK处理完成，"
                   "自动检查下一条任务\n";

            if (!publish_one_pending(
                    db, mqtt, mqtt_state)) {
                std::cerr
                    << "[OutboxWorker] "
                       "下一条任务发布失败\n";
            }
        }

        // 定时等待，同时允许stop()立即唤醒
        std::unique_lock<std::mutex> lock(mutex_);

        bool should_stop = cv_.wait_for(
            lock,
            std::chrono::milliseconds(50),
            [this] {
                return stop_requested_;
            }
        );

        if (should_stop) {
            break;
        }
    }

    mosquitto_disconnect(mqtt);
    mosquitto_destroy(mqtt);
    MosquittoRuntime::release();

    sqlite3_finalize(task_stmt);
    sqlite3_finalize(stmt);
    sqlite3_close(db);

    std::cout
        << "[OutboxWorker] 线程安全退出\n";
}
