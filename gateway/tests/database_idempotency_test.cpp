#include "database/Database.h"

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <sqlite3.h>
#include <string>

using Result = Database::InsertResult;

// 构造一条测试数据
Telemetry make_data(
    const std::string& device,
    const std::string& msg_id,
    double temp)
{
    Telemetry data{};

    data.source_ts_ms = 1794900000000LL;
    data.device = device;
    data.group_name = "group-1";
    data.temp_c = temp;
    data.humidity_pct = 65.0;
    data.switch_state = 1;
    data.device_counter = 1;
    data.msg_id = msg_id;

    return data;
}

// 检查返回结果是否符合预期
bool check_result(
    const std::string& name,
    Result actual,
    Result expected)
{
    bool ok = (actual == expected);

    std::cout << name << "："
              << (ok ? "PASS" : "FAIL")
              << '\n';

    return ok;
}

int main()
{
    const std::string path =
        "gateway/data/telemetry_aw02_idempotency_test.db";

    if (std::filesystem::exists(path)) {
        std::cerr
            << "测试数据库已存在，拒绝覆盖："
            << path << '\n';
        return 2;
    }

    Database db;

    if (!db.open(path)) {
        return 1;
    }

    // 测试1：首次写入
    std::cout << "===== 测试1：首次写入 =====\n";

    auto original = make_data(
        "idem-device", "msg-001", 26.5
    );

    if (!check_result(
            "首次写入",
            db.insertIdempotent(original),
            Result::Inserted)) {
        return 1;
    }

    // 测试2：完全相同的数据重复写入
    std::cout << "===== 测试2：重复消息 =====\n";

    if (!check_result(
            "相同消息",
            db.insertIdempotent(original),
            Result::Duplicate)) {
        return 1;
    }

    // 测试3：相同ID，不同数据
    std::cout << "===== 测试3：内容冲突 =====\n";

    auto conflicting = original;
    conflicting.temp_c = 29.0;

    if (!check_result(
            "相同ID不同温度",
            db.insertIdempotent(conflicting),
            Result::Conflict)) {
        return 1;
    }

    // 测试4：相同ID，但属于不同设备
    std::cout << "===== 测试4：不同设备 =====\n";

    auto another_device = original;
    another_device.device = "idem-device-02";

    if (!check_result(
            "不同设备相同ID",
            db.insertIdempotent(another_device),
            Result::Inserted)) {
        return 1;
    }

    // 测试5：新的消息ID
    std::cout << "===== 测试5：新消息 =====\n";

    auto recovered = original;
    recovered.msg_id = "msg-002";
    recovered.temp_c = 24.5;
    recovered.device_counter = 2;

    if (!check_result(
            "新消息ID",
            db.insertIdempotent(recovered),
            Result::Inserted)) {
        return 1;
    }

    // 测试6：兼容没有msg_id的旧格式数据
    std::cout << "===== 测试6：旧格式兼容 =====\n";

    auto legacy = make_data(
        "legacy-device", "", 23.5
    );

    if (!check_result(
            "旧格式第一次",
            db.insertIdempotent(legacy),
            Result::Inserted)) {
        return 1;
    }

    if (!check_result(
            "旧格式第二次",
            db.insertIdempotent(legacy),
            Result::Inserted)) {
        return 1;
    }

    db.close();

    // 测试7：人为制造真正的SQLite错误
    std::cout << "===== 测试7：数据库执行错误 =====\n";

    sqlite3* raw = nullptr;

    if (sqlite3_open(path.c_str(), &raw) != SQLITE_OK) {
        std::cerr << "打开故障注入数据库失败\n";
        if (raw) sqlite3_close(raw);
        return 1;
    }

    const char* fault_sql = R"SQL(
        CREATE TRIGGER trg_aw02_idempotency_fault
        BEFORE INSERT ON telemetry
        WHEN NEW.device = 'fault-device'
        BEGIN
            SELECT RAISE(
                ABORT,
                'intentional idempotency test error'
            );
        END;
    )SQL";

    char* error = nullptr;

    int rc = sqlite3_exec(
        raw, fault_sql, nullptr, nullptr, &error
    );

    if (rc != SQLITE_OK) {
        std::cerr << "创建故障触发器失败："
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
        "fault-device", "msg-fault", 30.0
    );

    if (!check_result(
            "SQLite真实写入错误",
            db.insertIdempotent(fault),
            Result::Error)) {
        return 1;
    }

    db.close();

    std::cout
        << "===== 所有幂等接口测试通过 =====\n";

    return 0;
}
