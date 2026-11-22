#include "database/Database.h"

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <sqlite3.h>
#include <string>

// 构造一条模拟采集数据
Telemetry make_data(
    const std::string& device,
    int counter,
    double temperature)
{
    Telemetry data{};

    data.source_ts_ms = 1794900000000LL + counter;
    data.device = device;
    data.group_name = "group-1";
    data.temp_c = temperature;
    data.humidity_pct = 65.0;
    data.switch_state = 1;
    data.device_counter = counter;

    return data;
}

// 查询数据库中的记录数量
bool check_count(
    sqlite3* db,
    const char* description,
    const char* sql,
    int expected)
{
    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db, sql, -1, &stmt, nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr << "查询准备失败："
                  << sqlite3_errmsg(db) << '\n';
        return false;
    }

    rc = sqlite3_step(stmt);

    if (rc != SQLITE_ROW) {
        std::cerr << "查询执行失败\n";
        sqlite3_finalize(stmt);
        return false;
    }

    int actual = sqlite3_column_int(stmt, 0);
    sqlite3_finalize(stmt);

    std::cout << description
              << "：实际=" << actual
              << "，预期=" << expected << '\n';

    return actual == expected;
}

int main()
{
    const std::string db_path =
        "gateway/data/telemetry_aw02_atomic_test.db";

    // 防止覆盖已有测试数据
    if (std::filesystem::exists(db_path)) {
        std::cerr
            << "测试数据库已经存在，请不要覆盖："
            << db_path << '\n';
        return 2;
    }

    // 测试1：预先提交一条正常数据
    std::cout
        << "===== 测试1：提交历史数据 =====\n";

    {
        Database db;

        if (!db.open(db_path)) {
            return 1;
        }

        if (!db.beginTransaction()) {
            return 1;
        }

        if (!db.insert(
                make_data("atomic-baseline", 1, 23.5))) {
            db.rollbackTransaction();
            return 1;
        }

        if (!db.commitTransaction()) {
            db.rollbackTransaction();
            return 1;
        }

        db.close();
    }

    std::cout << "历史数据提交成功\n";

    // 测试2：创建仅用于本实验的故障触发器
    std::cout
        << "===== 测试2：注入写入故障 =====\n";

    sqlite3* raw_db = nullptr;

    if (sqlite3_open(
            db_path.c_str(), &raw_db) != SQLITE_OK) {
        std::cerr << "打开测试数据库失败\n";
        if (raw_db) {
            sqlite3_close(raw_db);
        }
        return 1;
    }

    const char* fault_sql = R"SQL(
        CREATE TRIGGER trg_aw02_mid_batch_fail
        BEFORE INSERT ON telemetry
        WHEN NEW.device = 'atomic-fault'
        BEGIN
            SELECT RAISE(
                ABORT,
                'AW02 intentional mid-batch failure'
            );
        END;
    )SQL";

    char* error = nullptr;

    int rc = sqlite3_exec(
        raw_db,
        fault_sql,
        nullptr,
        nullptr,
        &error
    );

    if (rc != SQLITE_OK) {
        std::cerr << "创建故障触发器失败："
                  << (error ? error : "unknown")
                  << '\n';

        sqlite3_free(error);
        sqlite3_close(raw_db);
        return 1;
    }

    sqlite3_close(raw_db);

    std::cout << "故障触发器创建成功\n";

    // 测试3：同一事务中第一条成功，第二条失败
    std::cout
        << "===== 测试3：批次中途失败 =====\n";

    {
        Database db;

        if (!db.open(db_path)) {
            return 1;
        }

        if (!db.beginTransaction()) {
            return 1;
        }

        // 第一条成功，同时会产生HIGH_TEMP告警
        bool first_ok = db.insert(
            make_data("atomic-device", 10, 26.5)
        );

        if (!first_ok) {
            std::cerr << "第一条意外失败\n";
            db.rollbackTransaction();
            return 1;
        }

        std::cout
            << "第一条INSERT成功，但尚未COMMIT\n";

        // 第二条触发人为故障
        bool second_ok = db.insert(
            make_data("atomic-fault", 11, 29.0)
        );

        if (second_ok) {
            std::cerr << "故障注入没有生效\n";
            db.rollbackTransaction();
            return 1;
        }

        std::cout
            << "第二条INSERT按预期失败\n";

        // 整批回滚
        if (!db.rollbackTransaction()) {
            std::cerr << "事务回滚失败\n";
            return 1;
        }

        std::cout << "整批ROLLBACK成功\n";

        db.close();
    }

    // 测试4：查询最终数据库
    std::cout
        << "===== 测试4：验证事务原子性 =====\n";

    sqlite3* reader = nullptr;

    if (sqlite3_open_v2(
            db_path.c_str(),
            &reader,
            SQLITE_OPEN_READONLY,
            nullptr) != SQLITE_OK) {
        std::cerr << "打开只读数据库失败\n";
        if (reader) {
            sqlite3_close(reader);
        }
        return 1;
    }

    bool all_ok = true;

    all_ok &= check_count(
        reader,
        "已提交的历史记录",
        "SELECT COUNT(*) FROM telemetry "
        "WHERE device='atomic-baseline';",
        1
    );

    all_ok &= check_count(
        reader,
        "失败批次残留记录",
        "SELECT COUNT(*) FROM telemetry "
        "WHERE device IN ('atomic-device', "
        "'atomic-fault');",
        0
    );

    all_ok &= check_count(
        reader,
        "失败批次残留告警",
        "SELECT COUNT(*) FROM alarm_events "
        "WHERE device='atomic-device';",
        0
    );

    all_ok &= check_count(
        reader,
        "失败批次残留状态",
        "SELECT COUNT(*) FROM alarm_state "
        "WHERE device='atomic-device';",
        0
    );

    sqlite3_close(reader);

    if (!all_ok) {
        std::cerr
            << "事务原子性验证失败\n";
        return 1;
    }

    std::cout
        << "===== 所有原子性测试通过 =====\n";

    return 0;
}
