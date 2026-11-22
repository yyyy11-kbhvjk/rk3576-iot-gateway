#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>

#include <mosquitto.h>
#include <sqlite3.h>

using Clock = std::chrono::steady_clock;

struct OutboxJob {
    std::int64_t id = 0;
    std::string event_id;
    std::string payload;
};

struct MqttState {
    bool connected = false;
    bool published = false;
    int message_id = -1;
};

void on_connect(
    mosquitto*, void* userdata, int rc)
{
    auto* state = static_cast<MqttState*>(userdata);
    state->connected = (rc == 0);
}

void on_publish(
    mosquitto*, void* userdata, int mid)
{
    auto* state = static_cast<MqttState*>(userdata);

    if (mid == state->message_id) {
        state->published = true;
    }
}

bool execute_sql(sqlite3* db, const char* sql)
{
    int rc = sqlite3_exec(
        db, sql, nullptr, nullptr, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr << "SQLite错误："
                  << sqlite3_errmsg(db) << '\n';
        return false;
    }

    return true;
}

// 读取最早的PENDING任务，并记录一次尝试。
// 返回值：1=获取成功，0=无任务，-1=错误
int acquire_job(sqlite3* db, OutboxJob& job)
{
    if (!execute_sql(db, "BEGIN IMMEDIATE;")) {
        return -1;
    }

    const char* select_sql =
        "SELECT id, event_id, payload "
        "FROM outbox "
        "WHERE status='PENDING' "
        "ORDER BY id LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db, select_sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        execute_sql(db, "ROLLBACK;");
        return -1;
    }

    rc = sqlite3_step(stmt);

    if (rc == SQLITE_DONE) {
        sqlite3_finalize(stmt);
        execute_sql(db, "ROLLBACK;");
        return 0;
    }

    if (rc != SQLITE_ROW) {
        sqlite3_finalize(stmt);
        execute_sql(db, "ROLLBACK;");
        return -1;
    }

    job.id = sqlite3_column_int64(stmt, 0);

    job.event_id =
        reinterpret_cast<const char*>(
            sqlite3_column_text(stmt, 1)
        );

    job.payload =
        reinterpret_cast<const char*>(
            sqlite3_column_text(stmt, 2)
        );

    sqlite3_finalize(stmt);

    const char* update_sql =
        "UPDATE outbox "
        "SET attempts=attempts+1 "
        "WHERE id=? AND status='PENDING';";

    rc = sqlite3_prepare_v2(
        db, update_sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        execute_sql(db, "ROLLBACK;");
        return -1;
    }

    sqlite3_bind_int64(stmt, 1, job.id);
    rc = sqlite3_step(stmt);

    bool updated =
        (rc == SQLITE_DONE &&
         sqlite3_changes(db) == 1);

    sqlite3_finalize(stmt);

    if (!updated) {
        execute_sql(db, "ROLLBACK;");
        return -1;
    }

    if (!execute_sql(db, "COMMIT;")) {
        execute_sql(db, "ROLLBACK;");
        return -1;
    }

    return 1;
}

bool publish_job(const OutboxJob& job)
{
    if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
        return false;
    }

    MqttState state;

    mosquitto* client = mosquitto_new(
        "rk3576-outbox-lab",
        true,
        &state
    );

    if (!client) {
        mosquitto_lib_cleanup();
        return false;
    }

    mosquitto_connect_callback_set(client, on_connect);
    mosquitto_publish_callback_set(client, on_publish);

    int rc = mosquitto_connect(
        client, "127.0.0.1", 1883, 10
    );

    if (rc == MOSQ_ERR_SUCCESS) {
        auto deadline =
            Clock::now() + std::chrono::seconds(3);

        while (!state.connected &&
               Clock::now() < deadline) {

            rc = mosquitto_loop(client, 100, 1);

            if (rc != MOSQ_ERR_SUCCESS) {
                break;
            }
        }
    }

    bool success = false;

    if (state.connected) {
        constexpr const char* topic =
            "rk3576/upstream/telemetry";

        rc = mosquitto_publish(
            client,
            &state.message_id,
            topic,
            static_cast<int>(job.payload.size()),
            job.payload.data(),
            1,
            false
        );

        if (rc == MOSQ_ERR_SUCCESS) {
            auto deadline =
                Clock::now() + std::chrono::seconds(3);

            while (!state.published &&
                   Clock::now() < deadline) {

                rc = mosquitto_loop(client, 100, 1);

                if (rc != MOSQ_ERR_SUCCESS) {
                    break;
                }
            }

            success = state.published;
        }
    }

    if (success) {
        std::cout
            << "Broker QoS1 PUBACK已收到\n";
    } else {
        std::cerr
            << "MQTT发送或Broker确认失败\n";
    }

    mosquitto_disconnect(client);
    mosquitto_destroy(client);
    mosquitto_lib_cleanup();

    return success;
}

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr
            << "用法：outbox_publish_once 数据库路径\n";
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

    OutboxJob job;
    int result = acquire_job(db, job);

    sqlite3_close(db);

    if (result == 0) {
        std::cout << "没有待发送任务\n";
        return 0;
    }

    if (result < 0) {
        std::cerr << "获取Outbox任务失败\n";
        return 1;
    }

    std::cout << "准备发送任务："
              << job.event_id << '\n';

    if (!publish_job(job)) {
        std::cerr
            << "任务仍为PENDING，等待后续重试\n";
        return 1;
    }

    std::cout
        << "本次发布完成，等待应用层ACK\n";

    return 0;
}
