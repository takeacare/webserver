/*
 * @Author       : mark
 * @Date         : 2020-06-15
 * @copyleft Apache 2.0
 */ 
#include "httpconn.h"
using namespace std;

const char* HttpConn::srcDir;
std::atomic<int> HttpConn::userCount;
bool HttpConn::isET;

HttpConn::HttpConn() { 
    fd_ = -1;
    addr_ = { 0 };
    isClose_ = true;
};

HttpConn::~HttpConn() { 
    Close(); 
};

void HttpConn::init(int fd, const sockaddr_in& addr) {
    assert(fd > 0);
    userCount++;
    addr_ = addr;
    fd_ = fd;
    writeBuff_.RetrieveAll();
    readBuff_.RetrieveAll();
    isClose_ = false;
    LOG_INFO("Client[%d](%s:%d) in, userCount:%d", fd_, GetIP(), GetPort(), (int)userCount);
}

void HttpConn::Close() {
    response_.CloseFile();
    if(isClose_ == false){
        isClose_ = true; 
        userCount--;
        close(fd_);
        LOG_INFO("Client[%d](%s:%d) quit, UserCount:%d", fd_, GetIP(), GetPort(), (int)userCount);
    }
}

int HttpConn::GetFd() const {
    return fd_;
};

struct sockaddr_in HttpConn::GetAddr() const {
    return addr_;
}

const char* HttpConn::GetIP() const {
    return inet_ntoa(addr_.sin_addr);
}

int HttpConn::GetPort() const {
    return addr_.sin_port;
}

ssize_t HttpConn::read(int* saveErrno) {
    ssize_t len = -1;
    do {
        len = readBuff_.ReadFd(fd_, saveErrno);
        if (len <= 0) {
            break;
        }
    } while (isET);
    return len;
}

ssize_t HttpConn::write(int* saveErrno) {
    ssize_t totalSent = 0;
    
    if (iov_[0].iov_len > 0) {
        ssize_t headerSent = 0;
        do {
            headerSent = writev(fd_, iov_, iovCnt_);
            if (headerSent <= 0) {
                *saveErrno = errno;
                return -1;
            }
            totalSent += headerSent;
            
            if (static_cast<size_t>(headerSent) >= iov_[0].iov_len) {
                size_t remaining = headerSent - iov_[0].iov_len;
                iov_[0].iov_len = 0;
                if (iovCnt_ == 2 && remaining > 0) {
                    iov_[1].iov_base = static_cast<char*>(iov_[1].iov_base) + remaining;
                    iov_[1].iov_len -= remaining;
                }
                break;
            } else {
                iov_[0].iov_base = static_cast<char*>(iov_[0].iov_base) + headerSent;
                iov_[0].iov_len -= headerSent;
                writeBuff_.Retrieve(headerSent);
            }
        } while (isET);
    }
    
    if (response_.FileFd() >= 0 && response_.FileLen() > response_.FileOffset()) {
        ssize_t fileSent = SendFileWithSendfile(saveErrno);
        if (fileSent < 0) {
            if (*saveErrno == EAGAIN) {
                return totalSent;
            }
            return -1;
        }
        totalSent += fileSent;
    }
    
    return totalSent;
}

ssize_t HttpConn::SendFileWithSendfile(int* saveErrno) {
    ssize_t len = -1;
    off_t offset = response_.FileOffset();
    size_t remaining = response_.FileLen() - offset;
    
    do {
        len = sendfile(fd_, response_.FileFd(), &offset, remaining);
        if (len > 0) {
            response_.AdvanceOffset(len);
            remaining -= len;
            LOG_DEBUG("sendfile sent %ld bytes, remaining %zu", len, remaining);
        } else if (len == 0) {
            break;
        } else {
            *saveErrno = errno;
            if (errno == EAGAIN || errno == EINTR) {
                return response_.FileOffset() > 0 ? static_cast<ssize_t>(response_.FileOffset()) : -1;
            }
            LOG_ERROR("sendfile error: %d", errno);
            return -1;
        }
    } while (isET && remaining > 0);
    
    return static_cast<ssize_t>(response_.FileOffset());
}

ssize_t HttpConn::SendFileWithWritev(int* saveErrno) {
    ssize_t len = -1;
    do {
        len = writev(fd_, iov_, iovCnt_);
        if(len <= 0) {
            *saveErrno = errno;
            break;
        }
        if(iov_[0].iov_len + iov_[1].iov_len  == 0) { break; }
        else if(static_cast<size_t>(len) > iov_[0].iov_len) {
            iov_[1].iov_base = (uint8_t*) iov_[1].iov_base + (len - iov_[0].iov_len);
            iov_[1].iov_len -= (len - iov_[0].iov_len);
            if(iov_[0].iov_len) {
                writeBuff_.RetrieveAll();
                iov_[0].iov_len = 0;
            }
        }
        else {
            iov_[0].iov_base = (uint8_t*)iov_[0].iov_base + len; 
            iov_[0].iov_len -= len; 
            writeBuff_.Retrieve(len);
        }
    } while(isET || ToWriteBytes() > 10240);
    return len;
}

bool HttpConn::process() {
    request_.Init();
    if(readBuff_.ReadableBytes() <= 0) {
        return false;
    }
    else if(request_.parse(readBuff_)) {
        LOG_DEBUG("%s", request_.path().c_str());
        response_.Init(srcDir, request_.path(), request_.IsKeepAlive(), 200);
    } else {
        response_.Init(srcDir, request_.path(), false, 400);
    }

    response_.MakeResponse(writeBuff_);
    iov_[0].iov_base = const_cast<char*>(writeBuff_.Peek());
    iov_[0].iov_len = writeBuff_.ReadableBytes();
    iovCnt_ = 1;

    if(response_.FileLen() > 0) {
        iovCnt_ = 2;
    }
    LOG_DEBUG("filesize:%zu, %d to write", response_.FileLen(), iovCnt_);
    return true;
}
