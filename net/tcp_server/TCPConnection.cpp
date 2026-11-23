#include "TCPConnection.h"

#include "TCPConnectionStorage.h"

namespace net {

TCPConnection::TCPConnection()
{
}

TCPConnection::~TCPConnection() {
}

void TCPConnection::close() {
    ::shutdown(_socket, SHUT_RDWR);
    ::close(_socket);
    _socket = -1;
    _bytesToDiscard = 0;
    _parser->reset();
    dealloc();
}

void TCPConnection::dealloc() {
    _storage->dealloc(this);
}

}
