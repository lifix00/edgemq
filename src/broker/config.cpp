#include "edgemq/broker/config.hpp"

namespace edgemq {

BrokerConfig g_config;

void config_defaults() {
    g_config = BrokerConfig{};
}

} // namespace edgemq
