#include "outbox/OutboxWorker.h"

#include <chrono>
#include <iostream>
#include <thread>

using namespace std::chrono_literals;

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr
            << "用法：测试程序 数据库路径\n";
        return 2;
    }

    OutboxWorker worker(argv[1]);

    std::cout
        << "===== 测试1：首次启动 =====\n";

    if (!worker.start()) {
        std::cerr << "启动失败\n";
        return 1;
    }

    std::this_thread::sleep_for(2300ms);

    std::cout
        << "===== 测试2：安全停止 =====\n";

    worker.stop();

    std::cout
        << "第一次停止成功\n";

    std::cout
        << "===== 测试3：重新启动 =====\n";

    if (!worker.start()) {
        std::cerr << "重新启动失败\n";
        return 1;
    }

    std::this_thread::sleep_for(1100ms);

    worker.stop();

    std::cout
        << "第二次停止成功\n";

    std::cout
        << "===== 所有生命周期测试完成 =====\n";

    return 0;
}
