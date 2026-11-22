#include "mqtt/MosquittoRuntime.h"

#include <iostream>

int main()
{
    if (!MosquittoRuntime::acquire()) {
        return 1;
    }

    auto* client_a = mosquitto_new(
        "runtime-test-a", true, nullptr
    );

    if (!client_a) {
        MosquittoRuntime::release();
        return 1;
    }

    if (!MosquittoRuntime::acquire()) {
        mosquitto_destroy(client_a);
        MosquittoRuntime::release();
        return 1;
    }

    auto* client_b = mosquitto_new(
        "runtime-test-b", true, nullptr
    );

    if (!client_b) {
        mosquitto_destroy(client_a);
        MosquittoRuntime::release();
        MosquittoRuntime::release();
        return 1;
    }

    std::cout << "[测试] 两个客户端创建成功\n";

    mosquitto_destroy(client_a);
    MosquittoRuntime::release();

    std::cout << "[测试] 客户端A已释放\n";

    // A释放后，B仍持有库的使用引用
    auto* client_c = mosquitto_new(
        "runtime-test-c", true, nullptr
    );

    if (!client_c) {
        std::cerr << "[测试] 库被提前清理\n";
        mosquitto_destroy(client_b);
        MosquittoRuntime::release();
        return 1;
    }

    std::cout
        << "[测试] 客户端B仍持有库，C创建成功\n";

    mosquitto_destroy(client_c);
    mosquitto_destroy(client_b);

    MosquittoRuntime::release();

    std::cout
        << "[测试] 最后一个引用释放，测试通过\n";

    return 0;
}
