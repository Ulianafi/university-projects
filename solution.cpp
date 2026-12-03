// BI-OSY homework, multithreaded message processing (Sentinel Hacker)
//
// goal of the task:
// receivers give 64bit fragments, every fragment has msg id, fragment count and payload
// fragments of one message come in random order, from different threads and can repeat
// when all fragments of a message are there, the message goes to CMsgSerializer (given by progtest)
// serializer assembles the fragments and countExpressions counts the result, we need the biggest one
// serializer works in batches and needs a fixed number of threads calling solve() at the same time
// results go to transmitters: send(id, count) if solved, incomplete(id) if not
// messages that never got all fragments are reported as incomplete in the end
// stop() must wait until everything is processed and sent
//
// my part is solution.cpp, the rest (progtest_solver.h, common.h, sample_tester.*) is from the course

#ifndef __PROGTEST__
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <climits>
#include <cfloat>
#include <cassert>
#include <cmath>
#include <iostream>
#include <iomanip>
#include <algorithm>
#include <numeric>
#include <vector>
#include <set>
#include <list>
#include <map>
#include <unordered_set>
#include <unordered_map>
#include <queue>
#include <stack>
#include <deque>
#include <memory>
#include <functional>
#include <thread>
#include <mutex>
#include <atomic>
#include <chrono>
#include <compare>
#include <condition_variable>
#include <span>
#include <optional>
#include "progtest_solver.h"
#include "sample_tester.h"
#endif /* __PROGTEST__ */
using namespace std;


// one batch of messages for one serializer, shared by all threads that call solve on it
struct pack {
    AMsgSerializer ser;
    int required;

    mutex res_mut;
    atomic<int> solved{0};
    // best count for every message id in this batch
    map<uint32_t, CBigInt> best_res;
    set<uint32_t> all_ids;
    int total_msgs = 0;
    list<vector<uint32_t>> all_p;
};

class CSentinelHacker {
public:

    // single thread version, just to check that solving one message works
    static bool seqSolve(const vector<uint64_t>& frags, CBigInt& res) {
        if (frags.empty()) return false;

        // all fragments must have same msg id and same count, otherwise it's broken
        uint32_t id = frags[0] >> SHIFT_MSG_ID;
        uint32_t c  = (frags[0] >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;
        if (frags.size() != (size_t)(c + 1)) return false;

        for (size_t i = 0; i < frags.size(); i++) {
            if ((frags[i] >> SHIFT_MSG_ID) != id) return false;
            if (((frags[i] >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT) != c) return false;
        }

        // found anything at all + best result so far
        bool    found = false;
        CBigInt best(0);
        mutex   m;
        auto    ser = createMsgSerializer();

        struct ctx_t { bool& found; CBigInt& best; mutex& m; };
        ctx_t ctx{found, best, m};

        vector<uint64_t> payloads;
        payloads.reserve(frags.size());
        // cut off id and count, serializer wants only payload
        uint64_t mask = (1ULL << SHIFT_FRAGMENT_CNT) - 1;

        for (size_t i = 0; i < frags.size(); i++)
            payloads.push_back(frags[i] & mask);

        // callback can be called more times, keep the biggest count
        ser->addProblem(payloads,
            [&ctx](uint32_t, const uint8_t* data, size_t bits) {
                CBigInt cnt = countExpressions(data, bits);
                lock_guard<mutex> lk(ctx.m);
                if (!ctx.found || cnt > ctx.best) {
                    ctx.best  = cnt;
                    ctx.found = true;
                }
            },
            [](uint32_t) {}
        );

        // serializer needs exactly totalThreads() threads calling solve
        uint32_t n = ser->totalThreads();
        vector<thread> ths;
        for (uint32_t i = 1; i < n; i++)
            ths.emplace_back([&ser]{ ser->solve(); });
        ser->solve();
        for (size_t i = 0; i < ths.size(); i++) ths[i].join();


        if (found) res = best;
        return found;
    }

    void addReceiver (AReceiver r) { recvs.push_back(r); }
    void addTransmitter(ATransmitter t) { trans.push_back(t); }

    // called by receivers and also from outside, collects fragments by msg id
    void addFragment(uint64_t frag) {
        uint32_t msg_id = frag >> SHIFT_MSG_ID;
        uint32_t count  = (frag >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;

        unique_lock<mutex> lk(ready_mut);
        // already done with this id, ignore duplicates
        if (d_id.count(msg_id)) return;

        auto& vec = pending[msg_id];

        // count must match the first fragment, else drop it
        if (!vec.empty()) {
            uint32_t expected_count = (vec[0] >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;
            if (count != expected_count) return;
        }

        if (std::find(vec.begin(), vec.end(), frag) == vec.end()) {
            vec.push_back(frag);

            // got all fragments -> message is ready for filler
            if (vec.size() == (size_t)(count + 1)) {
                auto done_frags = move(vec);
                pending.erase(msg_id);
                d_id.insert(msg_id);
                ready_q.push({msg_id, move(done_frags)});
                ready_cv.notify_one();
            }
        }
    }

    // receivers -> filler -> workers -> transmitters
    void start(unsigned n) {
        producers = static_cast<int>(recvs.size());
        is_stop = false;
        is_nowork = false;
        workers_left = static_cast<int>(n);
        filler_done = false;

        for (size_t i = 0; i < recvs.size(); i++)
            threads.emplace_back(&CSentinelHacker::recvThread, this, recvs[i]);

        threads.emplace_back(&CSentinelHacker::fillerThread, this);

        for (unsigned i = 0; i < n; i++)
            threads.emplace_back(&CSentinelHacker::workerThread, this);

        for (auto& t : trans)
            threads.emplace_back(&CSentinelHacker::transmitThread, this, t);
    }

    // no more fragments from outside, wait until everything is sent
    void stop() {
        {
            lock_guard<mutex> lk(ready_mut);
            is_stop = true;
            ready_cv.notify_all();
        }
        for (auto& t : threads) t.join();
        threads.clear();
        pending.clear();
        d_id.clear();
        while (!ready_q.empty()) ready_q.pop();
    }

private:
    vector<AReceiver>    recvs;
    vector<ATransmitter> trans;


    // fragments that are still waiting for the rest
    unordered_map<uint32_t, vector<uint64_t>> pending;
    // ids that are already complete
    unordered_set<uint32_t> d_id;

    // complete messages for filler
    mutex ready_mut;
    condition_variable ready_cv;
    queue<pair<uint32_t, vector<uint64_t>>> ready_q;
    // receivers still running
    int producers = 0;
    bool is_stop = false;

    // batches waiting for workers
    mutex cur_mut;
    condition_variable cur_cv;
    deque<shared_ptr<pack>> cur_pack;
    bool is_nowork = false;

    // results waiting for transmitters
    mutex res_mut;
    condition_variable res_cv;
    struct res { uint32_t id; bool ok; CBigInt val; };
    queue<res> results;
    int    workers_left = 0;
    bool filler_done  = false;

    vector<thread> threads;

    // reads until receiver says no more, last one wakes up filler
    void recvThread(AReceiver r) {
        uint64_t f;
        while (r->recv(f)) addFragment(f);

        lock_guard<mutex> lk(ready_mut);
        producers--;
        if (producers == 0) ready_cv.notify_all();
    }

    // push batch once for every thread it needs, so enough workers pick it up
    void flushBatch(shared_ptr<pack>& cur) {
        if (!cur || cur->total_msgs == 0) { cur = nullptr; return; }
        {
            lock_guard<mutex> lk(cur_mut);
            for (int i = 0; i < cur->required; i++)
                cur_pack.push_back(cur);
            cur_cv.notify_all();
        }
        cur = nullptr;
    }

   // takes ready messages and packs them into serializers
   void fillerThread() {
        shared_ptr<pack> cur;

        while (true) {
            pair<uint32_t, vector<uint64_t>> msg;
            {
                unique_lock<mutex> lk(ready_mut);
                ready_cv.wait(lk, [&]{
                 return !ready_q.empty() || (producers == 0 && is_stop);
                });
                if (ready_q.empty()) break;

                msg = move(ready_q.front());
                ready_q.pop();
            }

            // full serializer goes to workers, new one is created
            if (cur && !cur->ser->hasFreeCapacity())
                flushBatch(cur);

            if (!cur) {
                cur = make_shared<pack>();
                cur->ser = createMsgSerializer();
                cur->required = (int)cur->ser->totalThreads();
            }

            uint32_t msg_id = msg.first;
            vector<uint64_t>& frags = msg.second;

            cur->all_p.emplace_back();
            cur->all_ids.insert(msg_id);
            cur->total_msgs++;

            pack* p_cur = cur.get();
            uint32_t pup_id = msg_id;

            vector<uint64_t> payloads;
            payloads.reserve(frags.size());
            uint64_t mask = (1ULL << SHIFT_FRAGMENT_CNT) - 1;
            for (auto f : frags) payloads.push_back(f & mask);

            // every callback writes into its own batch, so batches don't block each other
            cur->ser->addProblem(payloads,
                [p_cur, pup_id](uint32_t, const uint8_t* data, size_t bits) {
                    CBigInt count = countExpressions(data, bits);
                    lock_guard<mutex> lk(p_cur->res_mut);
                    auto it = p_cur->best_res.find(pup_id);
                    if (it == p_cur->best_res.end() || count > it->second)
                        p_cur->best_res[pup_id] = count;
                },
                [](uint32_t) {}
            );

            if (!cur->ser->hasFreeCapacity()) flushBatch(cur);
        }

        // end of input: send last batch and mark leftover messages as incomplete
        flushBatch(cur);
        {
            lock_guard<mutex> lk(ready_mut);
            vector<uint32_t> inco_ids;
            for (auto& [id, _] : pending)
                inco_ids.push_back(id);
            pending.clear();

            lock_guard<mutex> rlk(res_mut);
            for (auto id : inco_ids)
                results.push({id, false, CBigInt(0)});
            filler_done = true;
            res_cv.notify_all();
        }

        {
            lock_guard<mutex> lk(cur_mut);
            is_nowork = true;
            cur_cv.notify_all();
        }
    }

    // workers take batches and call solve, last thread of a batch pushes results
    void workerThread() {
        while (true) {
            shared_ptr<pack> cur;
            {
                unique_lock<mutex> lk(cur_mut);
                cur_cv.wait(lk, [&]{
                    return !cur_pack.empty() || is_nowork;
                });
                if (cur_pack.empty()) break;

                cur = cur_pack.front();
                cur_pack.pop_front();
            }
            cur->ser->solve();

            // atomic counter, only one thread gets is_d == required
            int is_d = ++cur->solved;
            if (is_d == cur->required) {
                lock_guard<mutex> lk(res_mut);
                for (auto id : cur->all_ids) {
                    auto it = cur->best_res.find(id);
                    if (it != cur->best_res.end())
                        results.push({id, true, it->second});
                    else
                        results.push({id, false, CBigInt(0)});
                }
                res_cv.notify_all();
            }
        }

        {
            lock_guard<mutex> lk(res_mut);
            workers_left--;
            if (workers_left == 0) res_cv.notify_all();
        }
    }

    // sends results until workers and filler are finished
    void transmitThread(ATransmitter t) {
        while (true) {
            res r{0, false, CBigInt(0)};
            {
                unique_lock<mutex> lk(res_mut);
                res_cv.wait(lk, [&]{
                    return !results.empty() || (workers_left == 0 && filler_done);
                });
                if (results.empty()) break;
                r = move(results.front());
                results.pop();
            }
            if (r.ok) t->send(r.id, r.val);
            else      t->incomplete(r.id);
        }
    }

};

//-------------------------------------------------------------------------------------------------------------------------------------------------------------
#ifndef __PROGTEST__
int                                    main                                    ()
{
  using namespace std::placeholders;

  msgSerializerLimits ( 100, 1, 1, 1, 1 ); // friendly CMsgSerializer instances in sequential tests
  for ( const auto & x : g_TestSets )
  {
    CBigInt res;
    assert ( CSentinelHacker::seqSolve ( x . m_Fragments, res ) );
    assert ( CBigInt ( x . m_Result ) == res );
  }
  msgSerializerLimits ( 4, 3, 5, 2, 2 ); // more exciting boundaries for real runs

  CSentinelHacker test;
  auto            trans = std::make_shared<CExampleTransmitter> ();
  AReceiver       recv  = std::make_shared<CExampleReceiver> ( std::initializer_list<uint64_t> { 0x508e000072ba, 0x508a000004a1, 0x788a0000058c, 0x246700000092 } );

  test . addTransmitter ( trans );
  test . addReceiver ( recv );
  test . start ( 3 );

  static std::initializer_list<uint64_t> t1Data = { 0x247300061fa2, 0x246d00003977, 0x5c8e000029aa, 0x5c890000009b };
  std::thread t1 ( fragmentSender, std::bind ( &CSentinelHacker::addFragment, &test, _1 ), t1Data );

  static std::initializer_list<uint64_t> t2Data = { 0x788d000036c6, 0x788e00002ab0, 0x508a0000036c, 0x246b00000e2b };
  std::thread t2 ( fragmentSender, bind ( &CSentinelHacker::addFragment, &test, _1 ), t2Data );
  fragmentSender ( std::bind ( &CSentinelHacker::addFragment, &test, _1 ), std::initializer_list<uint64_t> { 0x508d0000007f, 0x5c8b00000aab, 0x788e00007d7d, 0x508d00002f0b, 0x7893000e6648, 0x5c8f00009f2d } );
  t1 . join ();
  t2 . join ();
  test . stop ();
  assert ( trans -> totalSent () == 2 );
  assert ( trans -> totalIncomplete () == 2 );
  return EXIT_SUCCESS;
}
#endif /* __PROGTEST__ */
