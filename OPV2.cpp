#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <vector>
#include <chrono>
#include <map>
#include <sstream>

std::recursive_mutex log_mutex;

std::string to_str(int num) {
    std::stringstream ss;
    ss << num;
    return ss.str();
}

void log_message(const std::string& msg) {
    std::lock_guard<std::recursive_mutex> lock(log_mutex);
    std::cout << msg << std::endl;
}

class TaskQueue {
private:
    std::queue<int> tasks;
    std::mutex mtx;
    std::condition_variable cv;
    bool done = false;

public:
    void push(int task) {
        {
            std::lock_guard<std::mutex> lock(mtx);
            tasks.push(task);
        }
        cv.notify_one();
    }

    bool pop(int& task) {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [this] { return !tasks.empty() || done; });

        if (tasks.empty() && done) return false;

        task = tasks.front();
        tasks.pop();
        return true;
    }

    void finish() {
        {
            std::lock_guard<std::mutex> lock(mtx);
            done = true;
        }
        cv.notify_all();
    }
};

thread_local int tasks_done = 0;
std::map<std::thread::id, int> stats;
std::mutex stats_mtx;

void producer(TaskQueue& q, int count) {
    log_message("Производитель старт");
    for (int i = 1; i <= count; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        q.push(i);
        std::cout << "Производитель: задача " << i << std::endl;
    }
    q.finish();
    log_message("Производитель стоп");
}

void consumer(TaskQueue& q, int id) {
    std::cout << "Потребитель " << id << " старт" << std::endl;

    int task;
    while (q.pop(task)) {
        tasks_done++;
        std::cout << "Потребитель " << id << ": задача " << task
            << " -> " << task * task << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }

    {
        std::lock_guard<std::mutex> lock(stats_mtx);
        stats[std::this_thread::get_id()] = tasks_done;
    }

    std::cout << "Потребитель " << id << " стоп" << std::endl;
}

int main() {
    setlocale(LC_ALL, "ru");
    std::cout << "=== Producer-Consumer ===\n\n";

    const int TASKS = 20;
    const int CONSUMERS = 3;

    TaskQueue queue;

    std::thread prod(producer, std::ref(queue), TASKS);
    std::vector<std::thread> cons;

    for (int i = 0; i < CONSUMERS; i++) {
        cons.emplace_back(consumer, std::ref(queue), i + 1);
    }

    prod.join();
    for (auto& c : cons) c.join();

    std::cout << "\n=== Статистика ===\n";
    int total = 0;
    for (auto it = stats.begin(); it != stats.end(); ++it) {
        std::cout << "Поток " << it->first << ": " << it->second << " задач\n";
        total += it->second;
    }
    std::cout << "Всего: " << total << " задач\n";
    return 0;
}