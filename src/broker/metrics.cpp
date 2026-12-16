#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"

#include <stdio.h>

namespace edgemq {

void metrics_connection_opened(void) {
    ++brokerState().accepted;
}
void metrics_connection_closed(void) {
    ++brokerState().closed;
}

void metrics_dump(void) {
    const auto &state = brokerState();
    auto totals = state.mainTraffic;
    for (const auto &worker : state.workerTraffic) {
        totals.received += worker.received;
        totals.sent += worker.sent;
        totals.dropped += worker.dropped;
        totals.bytesIn += worker.bytesIn;
        totals.bytesOut += worker.bytesOut;
    }
    int conn_active = 0;
    for (TcpConnection *c = connection_first(); c; c = connection_next(c)) {
        if (!c->dead)
            conn_active++;
    }

    size_t inflight = 0;
    size_t queued = 0;
    for (const auto &[client_id, session] : state.sessions.entries) {
        (void)client_id;
        inflight += session->inflight.size();
        queued += session->offline_queue.size();
    }

    printf("stats: conn_active=%d conn_accepted=%llu conn_closed=%llu "
           "sessions_persistent=%d subscriptions=%d retained=%d inflight=%zu "
           "queued=%zu messages_received=%llu messages_sent=%llu "
           "messages_dropped=%llu bytes_in=%llu bytes_out=%llu\n",
           conn_active, state.accepted, state.closed, session_persistent_count(),
           subscription_count(), retained_count(), inflight, queued, totals.received, totals.sent,
           totals.dropped, totals.bytesIn, totals.bytesOut);
    fflush(stdout);
}

} // namespace edgemq
