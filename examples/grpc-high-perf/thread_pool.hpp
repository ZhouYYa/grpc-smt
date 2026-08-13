// =============================================================================
// thread_pool.hpp - 通用 C++17 线程池（安全增强版）
// =============================================================================
// 功能：
//   1. 固定数量的工作线程，共享一个任务队列
//   2. submit() 提交任意可调用对象，返回 std::future 供异步获取结果
//   3. 线程安全：内部用 mutex + condition_variable 保护任务队列
//   4. 支持有界队列 + 拒绝策略（Abort / DiscardOldest / Block），防止 OOM
//   5. 支持 wait_for_tasks() 等待所有任务完成（不销毁池）
//
// 设计要点：
//   - 任务队列用 std::queue<std::function<void()>> 存储，用 lambda 抹平类型差异
//   - submit() 用 std::packaged_task 把可调用对象包装成 future
//   - submit() 用 lambda + std::tuple/std::apply 替代 std::bind，语义更清晰
//   - 析构时设置 stop_ 标志，唤醒所有线程，等待剩余任务执行完毕
//   - 工作线程在 wait 时释放锁，被唤醒后抢锁取任务，避免忙等待
//   - 工作线程执行任务时包裹 try-catch，防止异常逃逸导致 std::terminate
//   - 构造函数处理线程创建失败，保证异常安全（已创建线程会被正确 join）
//
// 性能考虑：
//   - 线程数建议设为 CPU 逻辑核心数（I/O 密集型可适当增加）
//   - 对于 gRPC 异步服务端，线程数 = CompletionQueue 的轮询线程数
//   - 可配置最大队列长度，超出时触发拒绝策略
//
// 注意事项：
//   - 禁止在任务内向同一线程池 submit 并 future::get() 等待，会导致死锁
//   - 如需传引用参数，请使用 std::ref() / std::cref()
// =============================================================================

#pragma once

#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

class ThreadPool {
public:
    // 拒绝策略（有界队列满时触发）
    enum class RejectPolicy {
        Abort,          // 抛出异常（默认）
        DiscardOldest,  // 丢弃队首最旧任务，腾出空间
        Block,          // 阻塞提交者，直到队列有空位
    };

    // 构造函数：启动 num_threads 个工作线程
    // max_queue_size: 最大队列长度，0 表示无限制
    explicit ThreadPool(size_t num_threads,
                        size_t max_queue_size = 0,
                        RejectPolicy policy = RejectPolicy::Abort)
        : stop_(false),
          active_tasks_(0),
          max_queue_size_(max_queue_size),
          reject_policy_(policy) {
        if (num_threads == 0) {
            throw std::invalid_argument("ThreadPool: num_threads must be > 0");
        }
        workers_.reserve(num_threads);
        try {
            for (size_t i = 0; i < num_threads; ++i) {
                // 每个工作线程执行的循环：取任务 -> 执行 -> 再取任务
                workers_.emplace_back([this] {
                    workerLoop();
                });
            }
        } catch (...) {
            // 线程创建失败：必须手动 shutdown 已创建的线程
            // 注意：构造函数抛异常时析构函数不会被调用，若不 join 已创建的
            // joinable 线程，workers_ 析构时会触发 std::terminate
            shutdown();
            throw;
        }
    }

    // 析构函数：停止接收新任务，等待所有工作线程结束
    ~ThreadPool() {
        shutdown();
    }

    // 禁止拷贝和移动
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    // 提交任务到线程池，返回 future 供异步获取结果
    // F: 可调用对象类型; Args...: 参数包
    // 返回 std::future<返回值类型>
    template <typename F, typename... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>> {
        using ReturnType = std::invoke_result_t<F, Args...>;

        // 用 lambda + std::tuple/std::apply 替代 std::bind
        // 优点：语义更清晰，参数完美转发，避免 std::bind 的隐式拷贝陷阱
        // 用 shared_ptr 包装 packaged_task，因为 lambda 需要拷贝捕获
        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            [callable = std::forward<F>(f),
             args_tuple = std::make_tuple(std::forward<Args>(args)...)]() mutable -> ReturnType {
                return std::apply(std::move(callable), std::move(args_tuple));
            }
        );

        // 获取 future（在把 task 包进 lambda 之前）
        std::future<ReturnType> result = task->get_future();

        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (stop_) {
                throw std::runtime_error("ThreadPool: cannot submit to stopped pool");
            }

            // 有界队列检查 + 拒绝策略
            if (max_queue_size_ > 0 && tasks_.size() >= max_queue_size_) {
                switch (reject_policy_) {
                    case RejectPolicy::Abort:
                        throw std::runtime_error(
                            "ThreadPool: task queue is full (max=" +
                            std::to_string(max_queue_size_) + ")");
                    case RejectPolicy::DiscardOldest:
                        tasks_.pop();  // 丢弃最旧任务
                        break;
                    case RejectPolicy::Block:
                        cv_not_full_.wait(lock, [this] {
                            return tasks_.size() < max_queue_size_ || stop_;
                        });
                        if (stop_) {
                            throw std::runtime_error(
                                "ThreadPool: pool stopped while waiting for queue space");
                        }
                        break;
                }
            }

            // 把 task 包装成 std::function<void()>
            // 注意：lambda 捕获 shared_ptr<packaged_task>，可安全拷贝
            tasks_.emplace([task]() { (*task)(); });
        }
        cv_.notify_one();  // 唤醒一个工作线程

        return result;
    }

    // 等待所有已提交任务完成（不停止线程池）
    // 注意：如果任务内部向同池 submit 并 wait，会死锁
    void wait_for_tasks() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_finished_.wait(lock, [this] {
            return tasks_.empty() && active_tasks_ == 0;
        });
    }

    // 返回工作线程数
    size_t worker_count() const { return workers_.size(); }

    // 返回当前待处理任务数（线程安全）
    size_t pending_tasks() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return tasks_.size();
    }

private:
    // 停止线程池并等待所有工作线程结束（构造异常 + 析构共用）
    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
        }
        cv_.notify_all();  // 唤醒所有等待的工作线程
        cv_not_full_.notify_all();  // 唤醒可能在等待队列空间的提交者
        for (auto& w : workers_) {
            if (w.joinable()) w.join();
        }
    }

    // 工作线程主循环
    void workerLoop() {
        for (;;) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                // 等待条件：队列非空 或 收到停止信号
                cv_.wait(lock, [this] {
                    return stop_ || !tasks_.empty();
                });

                // 停止且队列为空 -> 线程退出
                if (stop_ && tasks_.empty()) {
                    // 通知 wait_for_tasks()：可能所有任务已完成
                    if (active_tasks_ == 0) {
                        cv_finished_.notify_all();
                    }
                    return;
                }

                // 取出队首任务
                task = std::move(tasks_.front());
                tasks_.pop();
                ++active_tasks_;

                // 通知等待队列空间的提交者（Block 策略）
                if (max_queue_size_ > 0) {
                    cv_not_full_.notify_one();
                }
            }

            // 在锁外执行任务（不阻塞其他线程取任务）
            // 包裹 try-catch 防止异常逃逸导致 std::terminate
            try {
                task();
            } catch (...) {
                // 异常已被 packaged_task 捕获并存入 future
                // 此处兜底防止非预期异常（如 future_error）逃逸
            }

            {
                std::lock_guard<std::mutex> lock(mutex_);
                --active_tasks_;
                // 通知 wait_for_tasks()：任务可能已全部完成
                if (tasks_.empty() && active_tasks_ == 0) {
                    cv_finished_.notify_all();
                }
            }
        }
    }

    std::vector<std::thread>          workers_;        // 工作线程列表
    std::queue<std::function<void()>> tasks_;          // 任务队列
    mutable std::mutex                mutex_;          // 保护任务队列的互斥锁
    std::condition_variable           cv_;             // 唤醒工作线程的条件变量
    std::condition_variable           cv_not_full_;    // 队列非满通知（Block 拒绝策略用）
    std::condition_variable           cv_finished_;    // 任务完成通知（wait_for_tasks 用）
    bool                              stop_;           // 停止标志（均在 mutex_ 保护下访问）
    size_t                            active_tasks_;   // 正在执行的任务数
    const size_t                      max_queue_size_; // 最大队列长度，0=无限制
    const RejectPolicy                reject_policy_;  // 拒绝策略
};
