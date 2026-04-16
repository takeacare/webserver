#include "subreactor.h"
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>

using namespace std;

namespace {
int SetFdNonblock(int fd) {
    assert(fd > 0);
    return fcntl(fd, F_SETFL, fcntl(fd, F_GETFD, 0) | O_NONBLOCK);
}
}

SubReactor::SubReactor(int id, int timeoutMS) 
    : id_(id), timeoutMS_(timeoutMS), isRunning_(false), isStop_(false),
      epoller_(new Epoller()), timer_(new HeapTimer()),
      connEvent_(EPOLLONESHOT | EPOLLRDHUP), listenEvent_(EPOLLRDHUP) {
}

SubReactor::~SubReactor() {
    Stop();
}

void SubReactor::Start() {
    if (isRunning_.exchange(true)) {
        return;
    }
    isStop_ = false;
    thread_ = make_unique<thread>(&SubReactor::Run, this);
}

void SubReactor::Stop() {
    if (!isRunning_.exchange(false)) {
        return;
    }
    isStop_ = true;
    cond_.notify_all();
    
    if (thread_ && thread_->joinable()) {
        thread_->join();
    }
    
    {
        lock_guard<mutex> locker(mtx_);
        for (auto& pair : connections_) {
            epoller_->DelFd(pair.first);
            close(pair.first);
        }
        connections_.clear();
    }
}

size_t SubReactor::GetConnectionCount() const {
    lock_guard<mutex> locker(mtx_);
    return connections_.size();
}

void SubReactor::AddConnection(int fd, const sockaddr_in& addr) {
    lock_guard<mutex> locker(mtx_);
    PendingTask task;
    task.type = PendingTask::ADD;
    task.fd = fd;
    task.addr = addr;
    pendingTasks_.push(task);
}

void SubReactor::RemoveConnection(int fd) {
    lock_guard<mutex> locker(mtx_);
    PendingTask task;
    task.type = PendingTask::REMOVE;
    task.fd = fd;
    pendingTasks_.push(task);
}

void SubReactor::Run() {
    LOG_INFO("SubReactor[%d] started", id_);
    
    while (isRunning_) {
        int timeMS = -1;
        
        {
            lock_guard<mutex> locker(mtx_);
            if (timeoutMS_ > 0 && !connections_.empty()) {
                int nextTick = timer_->GetNextTick();
                timeMS = nextTick > 0 ? nextTick : 0;
            }
        }
        
        int eventCnt = epoller_->Wait(timeMS);
        
        ProcessPendingTasks();
        
        for (int i = 0; i < eventCnt && isRunning_; i++) {
            int fd = epoller_->GetEventFd(i);
            uint32_t events = epoller_->GetEvents(i);
            HandleEvent(fd, events);
        }
        
        ProcessTimeouts();
    }
    
    LOG_INFO("SubReactor[%d] stopped", id_);
}

void SubReactor::ProcessPendingTasks() {
    lock_guard<mutex> locker(mtx_);
    
    while (!pendingTasks_.empty()) {
        PendingTask task = pendingTasks_.front();
        pendingTasks_.pop();
        
        if (task.type == PendingTask::ADD) {
            int fd = task.fd;
            connections_[fd].init(fd, task.addr);
            if (timeoutMS_ > 0) {
                timer_->add(fd, timeoutMS_, [this, fd]() {
                    lock_guard<mutex> locker(mtx_);
                    timeoutFds_.push_back(fd);
                });
            }
            epoller_->AddFd(fd, EPOLLIN | connEvent_);
            SetFdNonblock(fd);
            LOG_INFO("SubReactor[%d] - Client[%d](%s:%d) added", id_, fd, 
                     inet_ntoa(task.addr.sin_addr), ntohs(task.addr.sin_port));
        } else if (task.type == PendingTask::REMOVE) {
            int fd = task.fd;
            auto it = connections_.find(fd);
            if (it != connections_.end()) {
                LOG_INFO("SubReactor[%d] - Client[%d] removed", id_, fd);
                epoller_->DelFd(fd);
                it->second.Close();
                connections_.erase(it);
            }
        }
    }
}

void SubReactor::ProcessTimeouts() {
    vector<int> fds;
    {
        lock_guard<mutex> locker(mtx_);
        fds.swap(timeoutFds_);
    }
    
    for (int fd : fds) {
        lock_guard<mutex> locker(mtx_);
        auto it = connections_.find(fd);
        if (it != connections_.end()) {
            LOG_INFO("SubReactor[%d] - Client[%d] timeout", id_, fd);
            epoller_->DelFd(fd);
            it->second.Close();
            connections_.erase(it);
        }
    }
}

void SubReactor::HandleEvent(int fd, uint32_t events) {
    lock_guard<mutex> locker(mtx_);
    auto it = connections_.find(fd);
    if (it == connections_.end()) {
        return;
    }
    
    HttpConn* client = &it->second;
    
    if (events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
        CloseConn(client);
    } else if (events & EPOLLIN) {
        DealRead(client);
    } else if (events & EPOLLOUT) {
        DealWrite(client);
    }
}

void SubReactor::DealRead(HttpConn* client) {
    assert(client);
    ExtentTime(client);
    
    int ret = -1;
    int readErrno = 0;
    ret = client->read(&readErrno);
    
    if (ret <= 0 && readErrno != EAGAIN) {
        CloseConn(client);
        return;
    }
    
    if (client->process()) {
        epoller_->ModFd(client->GetFd(), connEvent_ | EPOLLOUT);
    } else {
        epoller_->ModFd(client->GetFd(), connEvent_ | EPOLLIN);
    }
}

void SubReactor::DealWrite(HttpConn* client) {
    assert(client);
    ExtentTime(client);
    
    int ret = -1;
    int writeErrno = 0;
    ret = client->write(&writeErrno);
    
    if (client->ToWriteBytes() == 0) {
        if (client->IsKeepAlive()) {
            if (client->process()) {
                epoller_->ModFd(client->GetFd(), connEvent_ | EPOLLOUT);
            } else {
                epoller_->ModFd(client->GetFd(), connEvent_ | EPOLLIN);
            }
            return;
        }
    } else if (ret < 0) {
        if (writeErrno == EAGAIN) {
            epoller_->ModFd(client->GetFd(), connEvent_ | EPOLLOUT);
            return;
        }
    }
    CloseConn(client);
}

void SubReactor::CloseConn(HttpConn* client) {
    assert(client);
    int fd = client->GetFd();
    LOG_INFO("SubReactor[%d] - Client[%d] quit!", id_, fd);
    epoller_->DelFd(fd);
    client->Close();
    connections_.erase(fd);
}

void SubReactor::ExtentTime(HttpConn* client) {
    assert(client);
    if (timeoutMS_ > 0) {
        int fd = client->GetFd();
        timer_->adjust(fd, timeoutMS_);
    }
}
