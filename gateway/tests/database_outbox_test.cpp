#include "database/Database.h"

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <sqlite3.h>
#include <string>

using Result = Database::InsertResult;

Telemetry make_data(
    const std::string& device,
    const std::string& msg_id,
    double temp)
{
    Telemetry t{};

    t.source_ts_ms = 1794900003001LL;
    t.device = device;
    t.group_name = "group-1";
    t.temp_c = temp;
    t.humidity_pct = 65.0;
    t.switch_state = 1;
    t.device_counter = 1;
    t.msg_id = msg_id;

    return t;
}

int main()
{
    const std::string path =
        "gateway/data/telemetry_aw03_cpp_outbox_test.db";

    if (std::filesystem::exists(path)) {
        std::cerr << "测试数据库已存在，不覆盖\n";
        return 2;
    }

    Database db;

    if (!db.open(path)) {
        return 1;
    }

    std::cout << "===== 测试1：首次写入 =====\n";

    auto normal = make_data(
        "aw03-cpp-normal", "msg-001", 23.5
    );

    if (!db.beginTransaction()) {
        return 1;
    }

    auto result = db.insertWithOutbox(normal);

    if (result != Result::Inserted) {
        db.rollbackTransaction();
        return 1;
    }

    if (!db.commitTransaction()) {
        db.rollbackTransaction();
        return 1;
    }

    std::cout << "首次写入并提交：PASS\n";

    std::cout << "===== 测试2：重复消息 =====\n";

    if (!db.beginTransaction()) {
        return 1;
    }

    result = db.insertWithOutbox(normal);

    if (result != Result::Duplicate) {
        db.rollbackTransaction();
        return 1;
    }

    if (!db.commitTransaction()) {
        db.rollbackTransaction();
        return 1;
    }

    std::cout << "重复消息识别：PASS\n";

    db.close();

    std::cout << "===== 测试3：注入Outbox故障 =====\n";

    sqlite3* raw = nullptr;

    if (sqlite3_open(path.c_str(), &raw) != SQLITE_OK) {
        if (raw) sqlite3_close(raw);
        return 1;
    }

    const char* sql = R"SQL(
        CREATE TRIGGER trg_aw03_outbox_failure
        BEFORE INSERT ON outbox
        WHEN NEW.payload LIKE '%aw03-cpp-fault%'
        BEGIN
            SELECT RAISE(
                ABORT,
                'intentional outbox failure'
            );
        END;
    )SQL";

    char* error = nullptr;

    int rc = sqlite3_exec(
        raw, sql, nullptr, nullptr, &error
    );

    if (rc != SQLITE_OK) {
        std::cerr << "故障触发器创建失败："
                  << (error ? error : "unknown")
                  << '\n';
        sqlite3_free(error);
        sqlite3_close(raw);
        return 1;
    }

    sqlite3_close(raw);

    if (!db.open(path)) {
        return 1;
    }

    auto fault = make_data(
        "aw03-cpp-fault", "msg-002", 26.5
    );

    if (!db.beginTransaction()) {
        return 1;
    }

    result = db.insertWithOutbox(fault);

    if (result != Result::Error) {
        db.rollbackTransaction();
        std::cerr << "故障未被正确识别\n";
        return 1;
    }

    if (!db.rollbackTransaction()) {
        std::cerr << "事务回滚失败\n";
        return 1;
    }

    std::cout << "Outbox错误识别与回滚：PASS\n";

    db.close();

    std::cout
        << "===== 所有Outbox接口测试通过 =====\n";

    return 0;
}
