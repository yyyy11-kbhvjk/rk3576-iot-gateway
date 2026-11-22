#pragma once

#include <cstddef>
#include <mutex>
#include <mosquitto.h>

// 整个进程共享的Mosquitto库生命周期管理器
class MosquittoRuntime {
public:
    // 获取一个使用引用
    static bool acquire()
    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (users_ == 0) {
            if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
                return false;
            }
        }

        ++users_;
        return true;
    }

    // 客户端销毁后释放引用
    static void release()
    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (users_ == 0) {
            return;
        }

        --users_;

        if (users_ == 0) {
            mosquitto_lib_cleanup();
        }
    }

private:
    inline static std::mutex mutex_{};
    inline static std::size_t users_ = 0;
};
