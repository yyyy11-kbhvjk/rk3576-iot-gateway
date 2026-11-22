#include "outbox/OutboxWorker.h"

#include <chrono>
#include <iostream>
#include <thread>

int main(int argc, char* argv[])
{
    if (argc != 2) {
        std::cerr << "用法：程序 数据库路径\n";
        return 2;
    }

    OutboxWorker worker(argv[1]);

    std::cout << "[测试] 启动Worker\n";

    if (!worker.start()) {
        return 1;
    }

    std::cout
        << "[测试] 保持线程运行7秒\n";

    std::this_thread::sleep_for(
        std::chrono::seconds(7)
    );

    worker.stop();

    std::cout
        << "[测试] Worker正常退出\n";

    return 0;
}
