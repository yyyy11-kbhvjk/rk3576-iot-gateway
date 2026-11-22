#include <csignal>
#include <iostream>
#include <string>

#include <mosquitto.h>
#include <sqlite3.h>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

volatile std::sig_atomic_t running = 1;

void handle_signal(int)
{
    running = 0;
}

struct Context {
    sqlite3* db = nullptr;
};

enum class SaveResult {
    Inserted,
    Duplicate,
    Conflict,
    Error
};

// 执行不需要返回结果的SQL
bool exec_sql(sqlite3* db, const char* sql)
{
    char* error = nullptr;

    int rc = sqlite3_exec(
        db, sql, nullptr, nullptr, &error
    );

    if (rc != SQLITE_OK) {
        std::cerr << "[SQLite] "
                  << (error ? error : sqlite3_errmsg(db))
                  << '\n';
        sqlite3_free(error);
        return false;
    }

    return true;
}

// 同一个event_id只能对应同一份消息内容
SaveResult save_event(
    sqlite3* db,
    const std::string& event_id,
    const std::string& payload)
{
    if (!exec_sql(db, "BEGIN IMMEDIATE;")) {
        return SaveResult::Error;
    }

    sqlite3_stmt* stmt = nullptr;

    const char* insert_sql =
        "INSERT INTO upstream_events(event_id,payload) "
        "VALUES(?,?) "
        "ON CONFLICT(event_id) DO NOTHING;";

    int rc = sqlite3_prepare_v2(
        db, insert_sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        exec_sql(db, "ROLLBACK;");
        return SaveResult::Error;
    }

    sqlite3_bind_text(
        stmt, 1, event_id.c_str(),
        -1, SQLITE_TRANSIENT
    );

    sqlite3_bind_text(
        stmt, 2, payload.c_str(),
        -1, SQLITE_TRANSIENT
    );

    rc = sqlite3_step(stmt);

    bool insert_ok = (rc == SQLITE_DONE);
    bool inserted =
        insert_ok && sqlite3_changes(db) == 1;

    if (!insert_ok) {
        std::cerr << "[SQLite] INSERT失败："
                  << sqlite3_errmsg(db) << '\n';
    }

    sqlite3_finalize(stmt);

    if (!insert_ok) {
        exec_sql(db, "ROLLBACK;");
        return SaveResult::Error;
    }

    SaveResult result = SaveResult::Inserted;

    // 已有相同event_id，检查是不是相同内容
    if (!inserted) {
        const char* select_sql =
            "SELECT payload FROM upstream_events "
            "WHERE event_id=?;";

        rc = sqlite3_prepare_v2(
            db, select_sql, -1, &stmt, nullptr
        );

        if (rc != SQLITE_OK) {
            exec_sql(db, "ROLLBACK;");
            return SaveResult::Error;
        }

        sqlite3_bind_text(
            stmt, 1, event_id.c_str(),
            -1, SQLITE_TRANSIENT
        );

        rc = sqlite3_step(stmt);

        if (rc == SQLITE_ROW) {
            const auto* old_payload =
                reinterpret_cast<const char*>(
                    sqlite3_column_text(stmt, 0)
                );

            if (old_payload &&
                payload == old_payload) {
                result = SaveResult::Duplicate;
            } else {
                result = SaveResult::Conflict;
            }
        } else {
            result = SaveResult::Error;
        }

        sqlite3_finalize(stmt);
    }

    if (result == SaveResult::Conflict ||
        result == SaveResult::Error) {
        exec_sql(db, "ROLLBACK;");
        return result;
    }

    if (!exec_sql(db, "COMMIT;")) {
        exec_sql(db, "ROLLBACK;");
        return SaveResult::Error;
    }

    return result;
}

// MQTT连接成功后订阅上游数据
void on_connect(
    mosquitto* client, void*, int rc)
{
    if (rc != 0) {
        std::cerr << "[MQTT] 连接被拒绝："
                  << rc << '\n';
        return;
    }

    std::cout << "[MQTT] 已连接Broker\n";

    int sub_rc = mosquitto_subscribe(
        client,
        nullptr,
        "rk3576/upstream/telemetry",
        1
    );

    if (sub_rc != MOSQ_ERR_SUCCESS) {
        std::cerr << "[MQTT] 订阅请求失败\n";
    }
}

void on_subscribe(
    mosquitto*, void*, int,
    int, const int*)
{
    std::cout
        << "[MQTT] 上游订阅已确认\n";
}

// 接收业务消息，先持久化，后发送ACK
void on_message(
    mosquitto* client,
    void* userdata,
    const mosquitto_message* message)
{
    auto* context =
        static_cast<Context*>(userdata);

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

        json data = json::parse(raw);

        if (!data.contains("event_id") ||
            !data["event_id"].is_string()) {
            std::cerr
                << "[上游] 缺少有效event_id\n";
            return;
        }

        std::string event_id =
            data["event_id"].get<std::string>();

        if (event_id.empty() ||
            event_id.size() > 128) {
            std::cerr
                << "[上游] event_id长度非法\n";
            return;
        }

        SaveResult result = save_event(
            context->db, event_id, raw
        );

        if (result == SaveResult::Inserted) {
            std::cout
                << "[上游] 新消息已持久化："
                << event_id << '\n';

        } else if (result == SaveResult::Duplicate) {
            std::cout
                << "[上游] 重复消息，已去重："
                << event_id << '\n';

        } else if (result == SaveResult::Conflict) {
            std::cerr
                << "[上游] event_id内容冲突："
                << event_id << '\n';
            return;

        } else {
            std::cerr
                << "[上游] 数据库写入失败，不发送ACK\n";
            return;
        }

        // COMMIT成功后才生成业务ACK
        json ack = {
            {"event_id", event_id},
            {"status", "ACKED"}
        };

        std::string ack_text = ack.dump();

        int rc = mosquitto_publish(
            client,
            nullptr,
            "rk3576/upstream/ack",
            static_cast<int>(ack_text.size()),
            ack_text.data(),
            1,
            false
        );

        if (rc == MOSQ_ERR_SUCCESS) {
            std::cout
                << "[上游] 应用层ACK已提交发布："
                << event_id << '\n';
        } else {
            std::cerr
                << "[上游] ACK发布失败，"
                << "原数据已保存，可接受重试\n";
        }

    } catch (const std::exception& e) {
        std::cerr
            << "[上游] 消息处理异常："
            << e.what() << '\n';
    }
}

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr
            << "用法：upstream_receiver 数据库路径\n";
        return 2;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    sqlite3* db = nullptr;

    if (sqlite3_open(
            argv[1], &db) != SQLITE_OK) {
        std::cerr << "打开上游数据库失败\n";
        if (db) sqlite3_close(db);
        return 1;
    }

    sqlite3_busy_timeout(db, 3000);

    const char* schema = R"SQL(
        CREATE TABLE IF NOT EXISTS upstream_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            received_at TEXT NOT NULL DEFAULT
                (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
        );
    )SQL";

    if (!exec_sql(db, schema)) {
        sqlite3_close(db);
        return 1;
    }

    if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
        sqlite3_close(db);
        return 1;
    }

    Context context{db};

    mosquitto* client = mosquitto_new(
        "rk3576-upstream-lab",
        true,
        &context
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

    int rc = mosquitto_connect(
        client, "127.0.0.1", 1883, 10
    );

    if (rc != MOSQ_ERR_SUCCESS) {
        std::cerr << "[MQTT] 初次连接失败\n";
        mosquitto_destroy(client);
        mosquitto_lib_cleanup();
        sqlite3_close(db);
        return 1;
    }

    std::cout
        << "[上游] C++接收服务启动成功\n"
        << "[上游] 数据库：" << argv[1] << '\n';

    int exit_code = 0;

    while (running) {
        rc = mosquitto_loop(client, 500, 1);

        if (rc != MOSQ_ERR_SUCCESS) {
            if (running) {
                std::cerr
                    << "[MQTT] 网络循环失败："
                    << mosquitto_strerror(rc) << '\n';
                exit_code = 1;
            }
            break;
        }
    }

    mosquitto_disconnect(client);
    mosquitto_destroy(client);
    mosquitto_lib_cleanup();
    sqlite3_close(db);

    std::cout << "[上游] 服务已退出\n";
    return exit_code;
}
