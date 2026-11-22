#include "Database.h"

#include <array>
#include <cerrno>
#include <cstdlib>
#include <sys/random.h>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include <sqlite3.h>
#include <nlohmann/json.hpp>

namespace {

// 使用Linux内核随机数生成UUID v4
bool generate_uuid_v4(std::string& result)
{
    std::array<unsigned char, 16> bytes{};

    std::size_t offset = 0;

    while (offset < bytes.size()) {
        auto n = getrandom(
            bytes.data() + offset,
            bytes.size() - offset,
            0
        );

        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }

            std::cerr
                << "getrandom读取失败\n";
            return false;
        }

        if (n == 0) {
            std::cerr
                << "getrandom未返回随机数据\n";
            return false;
        }

        offset += static_cast<std::size_t>(n);
    }

    // UUID version = 4
    bytes[6] =
        (bytes[6] & 0x0F) | 0x40;

    // UUID variant = RFC 4122 / RFC 9562
    bytes[8] =
        (bytes[8] & 0x3F) | 0x80;

    constexpr char hex[] =
        "0123456789abcdef";

    char text[36];
    std::size_t pos = 0;

    for (std::size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 ||
            i == 8 || i == 10) {
            text[pos++] = '-';
        }

        text[pos++] = hex[bytes[i] >> 4];
        text[pos++] = hex[bytes[i] & 0x0F];
    }

    result.assign(text, pos);
    return true;
}


// 执行 SQL，失败时打印错误
bool execute_sql(
    sqlite3* db,
    const std::string& sql,
    const char* label)
{
    char* message = nullptr;

    int rc = sqlite3_exec(
        db, sql.c_str(),
        nullptr, nullptr, &message
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << label << "失败："
            << (message ? message : sqlite3_errmsg(db))
            << '\n';

        sqlite3_free(message);
        return false;
    }

    sqlite3_free(message);
    return true;
}

// 读取原有温度告警规则
bool load_alarm_sql(std::string& sql)
{
    const char* env_path =
        std::getenv("RK3576_ALARM_SQL_FILE");

    std::vector<std::string> paths;

    if (env_path && *env_path) {
        paths.emplace_back(env_path);
    } else {
        paths = {
            "gateway/sql/temperature_alarm.sql",
            "sql/temperature_alarm.sql"
        };
    }

    for (const auto& path : paths) {
        std::ifstream file(path);

        if (!file) {
            continue;
        }

        std::ostringstream buffer;
        buffer << file.rdbuf();

        if (file.bad() || buffer.str().empty()) {
            std::cerr
                << "告警SQL文件读取失败或为空："
                << path << '\n';
            return false;
        }

        sql = buffer.str();
        return true;
    }

    std::cerr << "找不到温度告警SQL文件\n";
    return false;
}

// 检查旧数据库是否已有指定字段
bool has_column(
    sqlite3* db,
    const char* column,
    bool& found)
{
    found = false;

    sqlite3_stmt* stmt = nullptr;

    int rc = sqlite3_prepare_v2(
        db,
        "PRAGMA table_info(telemetry);",
        -1,
        &stmt,
        nullptr
    );

    if (rc != SQLITE_OK) {
        std::cerr
            << "检查数据表字段失败："
            << sqlite3_errmsg(db) << '\n';
        return false;
    }

    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const auto* name =
            reinterpret_cast<const char*>(
                sqlite3_column_text(stmt, 1)
            );

        if (name && std::string(name) == column) {
            found = true;
        }
    }

    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        std::cerr
            << "读取表结构失败："
            << sqlite3_errmsg(db) << '\n';
        return false;
    }

    return true;
}

// 读取 SQLite TEXT 字段
std::string read_text(
    sqlite3_stmt* stmt,
    int column)
{
    const auto* text =
        reinterpret_cast<const char*>(
            sqlite3_column_text(stmt, column)
        );

    return text ? std::string(text) : std::string();
}

} // namespace

Database::~Database()
{
    close();
}

bool Database::open(const std::string& path)
{
    close();

    if (sqlite3_open(path.c_str(), &db_) != SQLITE_OK) {
        std::cerr
            << "打开数据库失败："
            << (db_ ? sqlite3_errmsg(db_) : "内存不足")
            << '\n';

        close();
        return false;
    }

    sqlite3_busy_timeout(db_, 3000);

    if (!execute_sql(
            db_,
            "PRAGMA foreign_keys = ON;",
            "启用SQLite外键约束")) {
        close();
        return false;
    }

    std::string alarm_sql;

    if (!load_alarm_sql(alarm_sql)) {
        close();
        return false;
    }

    // 所有结构初始化及迁移放在同一事务中
    if (!execute_sql(
            db_,
            "BEGIN IMMEDIATE TRANSACTION;",
            "开始初始化事务")) {
        close();
        return false;
    }

    // 迁移中任一步失败，撤销全部结构变更
    auto abort_init = [&]() -> bool {
        execute_sql(
            db_,
            "ROLLBACK;",
            "回滚初始化事务"
        );
        close();
        return false;
    };

    // 全新数据库直接包含 msg_id 字段
    const char* schema = R"SQL(
        CREATE TABLE IF NOT EXISTS telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            received_at TEXT NOT NULL DEFAULT
                (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            source_ts_ms INTEGER NOT NULL,
            device TEXT NOT NULL,
            group_name TEXT NOT NULL,
            temp_c REAL NOT NULL,
            humidity_pct REAL NOT NULL,
            switch_state INTEGER NOT NULL,
            device_counter INTEGER NOT NULL,
            msg_id TEXT
        );
    )SQL";

    if (!execute_sql(
            db_, schema, "创建采集表")) {
        return abort_init();
    }

    // 旧数据库自动补充 msg_id
    bool found = false;

    if (!has_column(db_, "msg_id", found)) {
        return abort_init();
    }

    if (!found) {
        if (!execute_sql(
                db_,
                "ALTER TABLE telemetry "
                "ADD COLUMN msg_id TEXT;",
                "迁移msg_id字段")) {
            return abort_init();
        }
    }

    // 相同设备 + 相同消息ID 必须唯一
    // NULL 用于兼容旧格式，不参与去重
    const char* index_sql = R"SQL(
        CREATE UNIQUE INDEX IF NOT EXISTS
            ux_telemetry_device_msg_id
        ON telemetry(device, msg_id)
        WHERE msg_id IS NOT NULL;
    )SQL";

    if (!execute_sql(
            db_, index_sql, "创建消息唯一索引")) {
        return abort_init();
    }

    // 保留原有温度告警表和触发器
    if (!execute_sql(
            db_, alarm_sql, "创建告警表和触发器")) {
        return abort_init();
    }


    // 自动创建Outbox表和状态查询索引
    const char* outbox_sql = R"SQL(
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            telemetry_id INTEGER NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING'
                CHECK(status IN ('PENDING', 'SENT', 'ACKED')),
            attempts INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL DEFAULT
                (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            FOREIGN KEY(telemetry_id)
                REFERENCES telemetry(id)
        );

        CREATE INDEX IF NOT EXISTS idx_outbox_status
        ON outbox(status, id);
    )SQL";

    if (!execute_sql(
            db_, outbox_sql, "初始化Outbox表")) {
        return abort_init();
    }

    if (!execute_sql(
            db_, "COMMIT;", "提交初始化事务")) {
        return abort_init();
    }

    // 只忽略指定唯一索引造成的冲突
    const char* insert_sql = R"SQL(
        INSERT INTO telemetry (
            source_ts_ms,
            device,
            group_name,
            temp_c,
            humidity_pct,
            switch_state,
            device_counter,
            msg_id
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(device, msg_id)
        WHERE msg_id IS NOT NULL
        DO NOTHING;
    )SQL";

    if (sqlite3_prepare_v2(
            db_,
            insert_sql,
            -1,
            &insert_stmt_,
            nullptr) != SQLITE_OK) {

        std::cerr
            << "预编译INSERT失败："
            << sqlite3_errmsg(db_) << '\n';

        close();
        return false;
    }

    // 消息ID重复时，查询原始记录比较内容
    const char* lookup_sql = R"SQL(
        SELECT
            source_ts_ms,
            group_name,
            temp_c,
            humidity_pct,
            switch_state,
            device_counter
        FROM telemetry
        WHERE device = ? AND msg_id = ?
        LIMIT 1;
    )SQL";

    if (sqlite3_prepare_v2(
            db_,
            lookup_sql,
            -1,
            &lookup_stmt_,
            nullptr) != SQLITE_OK) {

        std::cerr
            << "预编译重复消息查询失败："
            << sqlite3_errmsg(db_) << '\n';

        close();
        return false;
    }


    // 预编译Outbox任务插入语句
    const char* outbox_insert_sql = R"SQL(
        INSERT INTO outbox (
            event_id,
            telemetry_id,
            payload,
            status
        )
        VALUES (?, ?, ?, 'PENDING');
    )SQL";

    if (sqlite3_prepare_v2(
            db_,
            outbox_insert_sql,
            -1,
            &outbox_stmt_,
            nullptr) != SQLITE_OK) {

        std::cerr
            << "预编译Outbox INSERT失败："
            << sqlite3_errmsg(db_) << '\n';

        close();
        return false;
    }

    std::cout
        << "Database模块初始化成功"
        << "（含msg_id自动迁移）\n";

    return true;
}

Database::InsertResult
Database::insertIdempotent(const Telemetry& data)
{
    if (!db_ || !insert_stmt_) {
        return InsertResult::Error;
    }

    sqlite3_reset(insert_stmt_);
    sqlite3_clear_bindings(insert_stmt_);

    // 绑定8个字段
    int rc = sqlite3_bind_int64(
        insert_stmt_, 1, data.source_ts_ms
    );

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_text(
            insert_stmt_, 2, data.device.c_str(),
            -1, SQLITE_TRANSIENT
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_text(
            insert_stmt_, 3, data.group_name.c_str(),
            -1, SQLITE_TRANSIENT
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_double(
            insert_stmt_, 4, data.temp_c
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_double(
            insert_stmt_, 5, data.humidity_pct
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_int(
            insert_stmt_, 6, data.switch_state
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_int(
            insert_stmt_, 7, data.device_counter
        );
    }

    if (rc == SQLITE_OK) {
        if (data.msg_id.empty()) {
            // 旧格式：数据库使用NULL，不进行消息去重
            rc = sqlite3_bind_null(insert_stmt_, 8);
        } else {
            rc = sqlite3_bind_text(
                insert_stmt_, 8, data.msg_id.c_str(),
                -1, SQLITE_TRANSIENT
            );
        }
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(insert_stmt_);
    }

    if (rc != SQLITE_DONE) {
        std::cerr
            << "数据库插入失败："
            << sqlite3_errmsg(db_) << '\n';

        sqlite3_reset(insert_stmt_);
        sqlite3_clear_bindings(insert_stmt_);

        return InsertResult::Error;
    }

    // sqlite3_changes不计入触发器间接修改的行
    bool inserted = (sqlite3_changes(db_) == 1);

    sqlite3_reset(insert_stmt_);
    sqlite3_clear_bindings(insert_stmt_);

    if (inserted) {
        return InsertResult::Inserted;
    }

    // 没有新增记录，可能是消息ID重复
    if (data.msg_id.empty() || !lookup_stmt_) {
        return InsertResult::Error;
    }

    sqlite3_reset(lookup_stmt_);
    sqlite3_clear_bindings(lookup_stmt_);

    rc = sqlite3_bind_text(
        lookup_stmt_, 1, data.device.c_str(),
        -1, SQLITE_TRANSIENT
    );

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_text(
            lookup_stmt_, 2, data.msg_id.c_str(),
            -1, SQLITE_TRANSIENT
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(lookup_stmt_);
    }

    InsertResult outcome = InsertResult::Error;

    if (rc == SQLITE_ROW) {
        // 比较除device和msg_id之外的所有业务字段
        bool equal =
            sqlite3_column_int64(lookup_stmt_, 0)
                == data.source_ts_ms &&
            read_text(lookup_stmt_, 1)
                == data.group_name &&
            sqlite3_column_double(lookup_stmt_, 2)
                == data.temp_c &&
            sqlite3_column_double(lookup_stmt_, 3)
                == data.humidity_pct &&
            sqlite3_column_int(lookup_stmt_, 4)
                == data.switch_state &&
            sqlite3_column_int(lookup_stmt_, 5)
                == data.device_counter;

        outcome = equal
            ? InsertResult::Duplicate
            : InsertResult::Conflict;

    } else {
        std::cerr
            << "重复消息查询失败："
            << sqlite3_errmsg(db_) << '\n';
    }

    sqlite3_reset(lookup_stmt_);
    sqlite3_clear_bindings(lookup_stmt_);

    return outcome;
}

// 保持旧接口，当前main.cpp可以继续编译

Database::InsertResult
Database::insertWithOutbox(const Telemetry& data)
{
    // 本接口必须在数据库事务中调用
    if (!db_ || !outbox_stmt_ || !in_transaction_) {
        std::cerr
            << "insertWithOutbox要求已开启事务\n";
        return InsertResult::Error;
    }

    // 第一步：执行已有的幂等插入逻辑
    InsertResult result = insertIdempotent(data);

    // 重复、冲突、错误均不生成新的Outbox任务
    if (result != InsertResult::Inserted) {
        return result;
    }

    // 获得本次新插入的采集记录ID
    sqlite3_int64 telemetry_id =
        sqlite3_last_insert_rowid(db_);

    if (telemetry_id <= 0) {
        std::cerr << "获取telemetry ID失败\n";
        return InsertResult::Error;
    }

    // 每条新Outbox事件生成独立的UUID v4
    // 历史事件ID保持不变
    std::string event_id;

    if (!generate_uuid_v4(event_id)) {
        std::cerr
            << "Outbox event_id生成失败\n";

        // 外层事务负责回滚
        return InsertResult::Error;
    }

    // 构建要转发到上游的JSON
    std::string payload_text;

    try {
        nlohmann::json payload = {
            {"event_id", event_id},
            {"telemetry_id", telemetry_id},
            {"device", data.device},
            {"msg_id", data.msg_id},
            {"source_ts_ms", data.source_ts_ms},
            {"group", data.group_name},
            {"temp_c", data.temp_c},
            {"humidity_pct", data.humidity_pct},
            {"switch_state", data.switch_state},
            {"device_counter", data.device_counter}
        };

        payload_text = payload.dump();

    } catch (const std::exception& e) {
        std::cerr
            << "Outbox JSON生成失败："
            << e.what() << '\n';

        return InsertResult::Error;
    }

    // 第二步：插入Outbox任务
    sqlite3_reset(outbox_stmt_);
    sqlite3_clear_bindings(outbox_stmt_);

    int rc = sqlite3_bind_text(
        outbox_stmt_, 1,
        event_id.c_str(),
        -1, SQLITE_TRANSIENT
    );

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_int64(
            outbox_stmt_, 2, telemetry_id
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_bind_text(
            outbox_stmt_, 3,
            payload_text.c_str(),
            -1, SQLITE_TRANSIENT
        );
    }

    if (rc == SQLITE_OK) {
        rc = sqlite3_step(outbox_stmt_);
    }

    bool success = (rc == SQLITE_DONE);

    if (!success) {
        std::cerr
            << "Outbox任务写入失败："
            << sqlite3_errmsg(db_) << '\n';
    }

    sqlite3_reset(outbox_stmt_);
    sqlite3_clear_bindings(outbox_stmt_);

    // 注意：这里不执行COMMIT
    // 由外层批量事务统一提交或回滚
    return success
        ? InsertResult::Inserted
        : InsertResult::Error;
}

bool Database::insert(const Telemetry& data)
{
    return insertIdempotent(data)
        == InsertResult::Inserted;
}

bool Database::beginTransaction()
{
    if (!db_ || !insert_stmt_ || in_transaction_) {
        return false;
    }

    if (!execute_sql(
            db_,
            "BEGIN IMMEDIATE TRANSACTION;",
            "开始批量事务")) {
        return false;
    }

    in_transaction_ = true;
    return true;
}

bool Database::commitTransaction()
{
    if (!db_ || !in_transaction_) {
        return false;
    }

    if (!execute_sql(
            db_, "COMMIT;", "提交批量事务")) {

        in_transaction_ =
            (sqlite3_get_autocommit(db_) == 0);

        return false;
    }

    in_transaction_ = false;
    return true;
}

bool Database::rollbackTransaction()
{
    if (!db_ || !in_transaction_) {
        return false;
    }

    bool success = execute_sql(
        db_, "ROLLBACK;", "回滚批量事务"
    );

    in_transaction_ =
        (sqlite3_get_autocommit(db_) == 0);

    return success;
}

void Database::close()
{
    if (db_ && in_transaction_) {
        rollbackTransaction();
    }

    if (outbox_stmt_) {
        sqlite3_finalize(outbox_stmt_);
        outbox_stmt_ = nullptr;
    }

    if (lookup_stmt_) {
        sqlite3_finalize(lookup_stmt_);
        lookup_stmt_ = nullptr;
    }

    if (insert_stmt_) {
        sqlite3_finalize(insert_stmt_);
        insert_stmt_ = nullptr;
    }

    if (db_) {
        int rc = sqlite3_close(db_);

        if (rc != SQLITE_OK) {
            std::cerr
                << "关闭数据库失败："
                << sqlite3_errmsg(db_) << '\n';
        } else {
            db_ = nullptr;
        }
    }
}
