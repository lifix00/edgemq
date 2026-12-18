#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"

#include <stdio.h>

namespace edgemq {

void dumpMetrics(const BrokerState &state) {
    auto totals = state.metrics.mainTraffic;
    for (const auto &worker : state.metrics.workerTraffic) {
        totals.received += worker.received;
        totals.sent += worker.sent;
        totals.dropped += worker.dropped;
        totals.bytesIn += worker.bytesIn;
        totals.bytesOut += worker.bytesOut;
    }
    int conn_active = 0;
    for (MqttConnection *connection = state.connections.first(); connection;
         connection = state.connections.next(connection)) {
        if (!connection->retired())
            conn_active++;
    }

    size_t inflight = 0;
    size_t queued = 0;
    for (const auto &[client_id, session] : state.sessions) {
        (void)client_id;
        inflight += session->pendingDeliveries().size();
        queued += session->queuedMessages().size();
    }

    printf("stats: conn_active=%d conn_accepted=%llu conn_closed=%llu "
           "sessions_persistent=%d subscriptions=%d retained=%d inflight=%zu "
           "queued=%zu messages_received=%llu messages_sent=%llu "
           "messages_dropped=%llu bytes_in=%llu bytes_out=%llu\n",
           conn_active, state.metrics.accepted, state.metrics.closed, state.sessions.persistentCount(),
           state.subscriptions.count(), state.retained.count(), inflight, queued, totals.received,
           totals.sent, totals.dropped, totals.bytesIn, totals.bytesOut);
    fflush(stdout);
}

} // edgemq 命名空间
