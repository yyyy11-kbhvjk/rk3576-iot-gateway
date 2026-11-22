#include "database/Database.h"

#include <iostream>

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr << "用法：程序 数据库路径\n";
        return 2;
    }

    Database db;

    if (!db.open(argv[1])) {
        std::cerr << "数据库初始化失败\n";
        return 1;
    }

    Telemetry a{
        1795353669391LL,
        "uuid-lab-device",
        "group-1",
        26.5,
        65.0,
        1,
        1,
        "uuid-lab-msg-a"
    };

    Telemetry b = a;
    b.source_ts_ms += 1000;
    b.device_counter = 2;
    b.msg_id = "uuid-lab-msg-b";

    Telemetry c = a;
    c.source_ts_ms += 2000;
    c.device_counter = 3;
    c.msg_id = "uuid-lab-msg-rollback";

    using Result = Database::InsertResult;

    std::cout << "===== 1. 测试事务和幂等 =====\n";

    if (!db.beginTransaction()) {
        return 1;
    }

    Result first = db.insertWithOutbox(a);
    Result duplicate = db.insertWithOutbox(a);
    Result second = db.insertWithOutbox(b);

    if (first != Result::Inserted ||
        duplicate != Result::Duplicate ||
        second != Result::Inserted) {

        db.rollbackTransaction();
        std::cerr << "幂等测试失败\n";
        return 1;
    }

    if (!db.commitTransaction()) {
        return 1;
    }

    std::cout << "新增2条、重复1条：通过\n";

    std::cout << "===== 2. 测试事务回滚 =====\n";

    if (!db.beginTransaction()) {
        return 1;
    }

    if (db.insertWithOutbox(c) != Result::Inserted) {
        db.rollbackTransaction();
        return 1;
    }

    if (!db.rollbackTransaction()) {
        return 1;
    }

    std::cout << "回滚执行成功\n";
    std::cout << "数据库测试程序退出\n";

    return 0;
}
