#include "edgemq/broker/codec.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/broker/topic_trie.hpp"
#include <benchmark/benchmark.h>
#include <string>

using namespace edgemq;

namespace {
void EncodeHeader(benchmark::State &state) {
    const auto length = static_cast<size_t>(state.range(0));
    for (auto _ : state) {
        auto header = edgemq::codec::encode(0x32, length);
        benchmark::DoNotOptimize(header);
    }
}
BENCHMARK(EncodeHeader)->Arg(64)->Arg(1024)->Arg(65536)->Arg(2097152);

void DecodeHeader(benchmark::State &state) {
    auto header = edgemq::codec::encode(0x32, state.range(0)).value();
    for (auto _ : state) {
        auto decoded = edgemq::codec::decode({header.bytes.data(), header.size});
        benchmark::DoNotOptimize(decoded);
    }
}
BENCHMARK(DecodeHeader)->Arg(64)->Arg(1024)->Arg(65536)->Arg(2097152);

int countHit(Subscription *sub, void *) {
    return sub != nullptr;
}

void MatchTopic(benchmark::State &state) {
    TopicTrie trie;
    Subscription marker{};
    auto insert = [&](const std::string &filter) {
        auto *node = trie.topic_trie_find_or_create(filter.c_str());
        if (node)
            node->subscribers = &marker;
        return node != nullptr;
    };
    bool ok = insert("ems/+/soc") && insert("ems/#");
    for (int i = 0; ok && i < state.range(0); ++i)
        ok = insert("ems/" + std::to_string(i) + "/soc");
    const auto topic = "ems/" + std::to_string(state.range(0) / 2) + "/soc";
    auto match = [&] {
        return trie.topic_trie_match(topic.data(), topic.size(), countHit, nullptr);
    };
    if (!ok || match() != 3) {
        state.SkipWithError("Expected one exact and two wildcard matches");
    } else {
        for (auto _ : state) {
            auto hits = match();
            benchmark::DoNotOptimize(hits);
        }
    }
    trie.topic_trie_init();
}
BENCHMARK(MatchTopic)->Arg(100)->Arg(20000);
} // namespace
