#include <chrono>
#include <iostream>
#include <string>

#include <mosquitto.h>
#include <sqlite3.h>
#include <nlohmann/json.hpp>

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

struct Context {
    sqlite3* db = nullptr;
    std::string expected_event_id;
    bool subscribed = false;
    bool finished = false;
    bool success = false;
};

// 根据event_id更新Outbox状态
bool mark_acked(sqlite3* db, const std::string& event_id)
{
    const char* sql =
        "UPDATE outbox "
        "SET status='ACKED' "
        "WHERE event_id=? AND status='PENDING';";

    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db, sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr << "[SQLite] SQL预编译失败\n";
        return false;
    }

    rc = sqlite3_bind_text(
        stmt, 1, event_id.c_str(),
        -1, SQLITE_TRANSIENT
    );

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(stmt);
    }

    bool updated =
        rc == SQLITE_DONE &&
        sqlite3_changes(db) == 1;

    if (rc != SQLITE_DONE) {
        std::cerr << "[SQLite] ACK更新失败："
                  << sqlite3_errmsg(db) << '\n';
    }

    sqlite3_finalize(stmt);
    return updated;
}

void on_connect(mosquitto* client, void*, int rc)
{
    if (rc != 0) {
        std::cerr << "[ACK接收] Broker拒绝连接\n";
        return;
    }

    int sub_rc = mosquitto_subscribe(
        client,
        nullptr,
        "rk3576/upstream/ack",
        1
    );

    if (sub_rc != MOSQ_ERR_SUCCESS) {
        std::cerr << "[ACK接收] 订阅请求失败\n";
    }
}

void on_subscribe(
    mosquitto*, void* userdata,
    int, int qos_count, const int* granted_qos)
{
    auto* ctx = static_cast<Context*>(userdata);

    if (qos_count > 0 &&
        granted_qos &&
        granted_qos[0] != 0x80) {

        ctx->subscribed = true;
        std::cout << "[ACK接收] 订阅已确认\n";
    }
}

void on_message(
    mosquitto*, void* userdata,
    const mosquitto_message* message)
{
    auto* ctx = static_cast<Context*>(userdata);

    if (!message || !message->payload ||
        message->payloadlen <= 0) {
        return;
    }

    try {
        std::string raw(
            static_cast<const char*>(message->payload),
            static_cast<std::size_t>(
                message->payloadlen
            )
        );

        json ack = json::parse(raw);

        if (!ack.is_object() ||
            !ack.contains("event_id") ||
            !ack.contains("status") ||
            !ack["event_id"].is_string() ||
            !ack["status"].is_string()) {

            std::cerr << "[ACK接收] ACK格式错误\n";
            return;
        }

        std::string event_id =
            ack["event_id"].get<std::string>();

        std::string status =
            ack["status"].get<std::string>();

        if (event_id != ctx->expected_event_id ||
            status != "ACKED") {

            std::cerr
                << "[ACK接收] 忽略不匹配的ACK\n";
            return;
        }

        std::cout
            << "[ACK接收] 收到业务ACK："
            << event_id << '\n';

        ctx->success = mark_acked(
            ctx->db, event_id
        );

        ctx->finished = true;

        if (ctx->success) {
            std::cout
                << "[ACK接收] 本地Outbox已更新为ACKED\n";
        } else {
            std::cerr
                << "[ACK接收] 更新失败或任务状态已改变\n";
        }

    } catch (const std::exception& e) {
        std::cerr
            << "[ACK接收] JSON解析异常："
            << e.what() << '\n';
    }
}

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr
            << "用法：outbox_ack_once 数据库路径\n";
        return 2;
    }

    sqlite3* db = nullptr;

    int rc = sqlite3_open_v2(
        argv[1],
        &db,
        SQLITE_OPEN_READWRITE,
        nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr << "打开数据库失败\n";
        if (db) sqlite3_close(db);
        return 1;
    }

    sqlite3_busy_timeout(db, 3000);

    const char* sql =
        "SELECT event_id FROM outbox "
        "WHERE status='PENDING' "
        "ORDER BY id LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;

    if (sqlite3_prepare_v2(
            db, sql, -1, &stmt, nullptr) != SQLITE_OK) {

        std::cerr << "查询Outbox失败\n";
        sqlite3_close(db);
        return 1;
    }

    rc = sqlite3_step(stmt);

    if (rc == SQLITE_DONE) {
        std::cout << "没有PENDING任务\n";
        sqlite3_finalize(stmt);
        sqlite3_close(db);
        return 0;
    }

    if (rc != SQLITE_ROW) {
        std::cerr << "读取待确认任务失败\n";
        sqlite3_finalize(stmt);
        sqlite3_close(db);
        return 1;
    }

    const auto* text =
        reinterpret_cast<const char*>(
            sqlite3_column_text(stmt, 0)
        );

    Context ctx;
    ctx.db = db;
    ctx.expected_event_id = text ? text : "";

    sqlite3_finalize(stmt);

    if (ctx.expected_event_id.empty()) {
        sqlite3_close(db);
        return 1;
    }

    if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
        sqlite3_close(db);
        return 1;
    }

    mosquitto* client = mosquitto_new(
        "rk3576-outbox-ack-once-lab",
        true,
        &ctx
    );

    if (!client) {
        mosquitto_lib_cleanup();
        sqlite3_close(db);
        return 1;
    }

    mosquitto_connect_callback_set(
        client, on_connect
    );

    mosquitto_subscribe_callback_set(
        client, on_subscribe
    );

    mosquitto_message_callback_set(
        client, on_message
    );

    rc = mosquitto_connect(
        client, "127.0.0.1", 1883, 10
    );

    if (rc != MOSQ_ERR_SUCCESS) {
        std::cerr << "MQTT连接失败\n";
        mosquitto_destroy(client);
        mosquitto_lib_cleanup();
        sqlite3_close(db);
        return 1;
    }

    std::cout << "[ACK接收] 等待任务："
              << ctx.expected_event_id << '\n';

    auto deadline =
        Clock::now() + std::chrono::seconds(15);

    while (!ctx.finished && Clock::now() < deadline) {
        rc = mosquitto_loop(client, 100, 1);

        if (rc != MOSQ_ERR_SUCCESS) {
            std::cerr
                << "[ACK接收] MQTT网络循环失败\n";
            break;
        }
    }

    if (!ctx.finished) {
        std::cerr << "[ACK接收] 等待ACK超时或中断\n";
    }

    mosquitto_disconnect(client);
    mosquitto_destroy(client);
    mosquitto_lib_cleanup();
    sqlite3_close(db);

    return ctx.success ? 0 : 1;
}
