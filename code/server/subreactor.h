/*
 * @Author       : mark
 * @Date         : 2020-06-17
 * @copyleft Apache 2.0
 */ 
#ifndef SUBREACTOR_H
#define SUBREACTOR_H

#include <thread>
#include <mutex>
#include <condition_variable>
#include <unordered_map>
#include <memory>
#include <atomic>
#include <vector>
#include <functional>
#include <queue>

#include "epoller.h"
#include "../log/log.h"
#include "../timer/heaptimer.h"
#include "../http/httpconn.h"

class SubReactor {
public:
    using ConnectionCallback = std::function<void(HttpConn*)>;

    SubReactor(int id, int timeoutMS);
    ~SubReactor();

    void Start();
    void Stop();

    void AddConnection(int fd, const sockaddr_in& addr);
    void RemoveConnection(int fd);

    int GetId() const { return id_; }
    size_t GetConnectionCount() const;

    void SetConnectionEvents(uint32_t events) { connEvent_ = events; }
    void SetListenEvents(uint32_t events) { listenEvent_ = events; }

private:
    void Run();
    void HandleEvent(int fd, uint32_t events);
    
    void DealRead(HttpConn* client);
    void DealWrite(HttpConn* client);
    void CloseConn(HttpConn* client);
    void ExtentTime(HttpConn* client);
    
    void ProcessPendingTasks();
    void ProcessTimeouts();

    int id_;
    int timeoutMS_;
    std::atomic<bool> isRunning_;
    std::atomic<bool> isStop_;
    
    std::unique_ptr<std::thread> thread_;
    std::unique_ptr<Epoller> epoller_;
    std::unique_ptr<HeapTimer> timer_;
    
    std::unordered_map<int, HttpConn> connections_;
    mutable std::mutex mtx_;
    std::condition_variable cond_;
    
    uint32_t connEvent_;
    uint32_t listenEvent_;
    
    struct PendingTask {
        enum Type { ADD, REMOVE };
        Type type;
        int fd;
        sockaddr_in addr;
    };
    std::queue<PendingTask> pendingTasks_;
    std::vector<int> timeoutFds_;
};

#endif // SUBREACTOR_H
