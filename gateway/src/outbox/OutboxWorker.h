#pragma once

#include <condition_variable>
#include <future>
#include <mutex>
#include <string>
#include <thread>

class OutboxWorker {
public:
    explicit OutboxWorker(std::string db_path);

    ~OutboxWorker();

    OutboxWorker(const OutboxWorker&) = delete;
    OutboxWorker& operator=(const OutboxWorker&) = delete;

    // 启动工作线程，并等待SQLite初始化结果
    bool start();

    // 通知线程停止，并等待它退出
    void stop();

private:
    void run(std::promise<bool> ready);

    std::string db_path_;

    std::thread worker_;

    std::mutex mutex_;
    std::condition_variable cv_;

    bool stop_requested_ = false;
};
