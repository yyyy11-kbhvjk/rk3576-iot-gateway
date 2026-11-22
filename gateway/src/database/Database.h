#pragma once

#include <cstdint>
#include <string>

struct sqlite3;
struct sqlite3_stmt;

struct Telemetry {
    std::int64_t source_ts_ms;
    std::string device;
    std::string group_name;

    double temp_c;
    double humidity_pct;

    int switch_state;
    int device_counter;

    // 消息唯一标识：旧格式可以为空
    std::string msg_id{};
};

class Database {
public:
    enum class InsertResult {
        Inserted,
        Duplicate,
        Conflict,
        Error
    };

    Database() = default;
    ~Database();

    Database(const Database&) = delete;
    Database& operator=(const Database&) = delete;

    bool open(const std::string& path);

    // 保留原接口，兼容现有 main.cpp
    bool insert(const Telemetry& data);

    // 新接口：区分新增、重复、内容冲突和错误
    InsertResult insertIdempotent(const Telemetry& data);

    // 要求调用方已经开启事务
    // 首次采集写入成功后，同事务创建Outbox任务
    InsertResult insertWithOutbox(const Telemetry& data);

    bool beginTransaction();
    bool commitTransaction();
    bool rollbackTransaction();

    void close();

private:
    sqlite3* db_ = nullptr;

    sqlite3_stmt* insert_stmt_ = nullptr;
    sqlite3_stmt* lookup_stmt_ = nullptr;
    sqlite3_stmt* outbox_stmt_ = nullptr;

    bool in_transaction_ = false;
};
