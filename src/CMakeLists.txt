add_library(broker_core
    broker/acl.cpp
    broker/codec.cpp
    broker/config.cpp
    broker/connection.cpp
    broker/metrics.cpp
    broker/mqtt.cpp
    broker/persistence.cpp
    broker/retained.cpp
    broker/server.cpp
    broker/session.cpp
    broker/subscription.cpp
    broker/topic_trie.cpp
    net/event_loop.cpp
    net/poller.cpp
    net/socket.cpp
)
target_compile_features(broker_core PUBLIC cxx_std_20)
target_include_directories(broker_core PUBLIC "${PROJECT_SOURCE_DIR}/include")
target_compile_options(broker_core PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(broker_core PUBLIC OpenSSL::SSL OpenSSL::Crypto Threads::Threads)

add_library(ems_gateway ems/gateway.cpp)
target_link_libraries(ems_gateway PUBLIC broker_core)
