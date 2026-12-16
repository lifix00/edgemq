#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"

#include <stdio.h>

void metrics_connection_opened(void) { ++brokerState().accepted; }
void metrics_connection_closed(void) { ++brokerState().closed; }

void metrics_dump(void) {
    const auto& state = brokerState();
    auto totals = state.mainTraffic;
    for (const auto& worker : state.workerTraffic) {
        totals.received += worker.received;
        totals.sent += worker.sent;
        totals.dropped += worker.dropped;
        totals.bytesIn += worker.bytesIn;
        totals.bytesOut += worker.bytesOut;
    }
    int conn_active = 0;
    for (connection_t *c = connection_first(); c; c = connection_next(c)) {
        if (!c->dead)
            conn_active++;
    }

    size_t inflight = 0;
    int queued = 0;
    for (session_t *s = session_first(); s; s = session_next(s)) {
        inflight += s->inflight.size();
        queued += s->queue_count;
    }

    printf("stats: conn_active=%d conn_accepted=%llu conn_closed=%llu "
           "sessions_persistent=%d subscriptions=%d retained=%d inflight=%zu "
           "queued=%d messages_received=%llu messages_sent=%llu "
           "messages_dropped=%llu bytes_in=%llu bytes_out=%llu\n",
           conn_active, state.accepted, state.closed,
           session_persistent_count(), subscription_count(), retained_count(),
           inflight, queued, totals.received, totals.sent, totals.dropped,
           totals.bytesIn, totals.bytesOut);
    fflush(stdout);
}
