#include <iostream>
#include <cstring>
#include <vector>
#include <atomic>
#include <thread>
#include <mutex>
#include <map>
#include <csignal>

extern "C"
{
#include <rte_common.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_ether.h>
#include <rte_cycles.h>
#include <rte_lcore.h>
}

#define NUM_MBUFS 8191
#define MBUF_CACHE_SIZE 250
#define BURST_SIZE 32

std::atomic<bool> force_quit{false};

struct MyProto
{
    uint32_t message_type;
    uint64_t seq_no;
    char message[64];
} __attribute__((packed));

static void signal_handler(int signum)
{
    std::cout << "Signal " << signum << " received, preparing to quit...\n";
    force_quit = true;
}

static int port_init(uint16_t port, struct rte_mempool *mbuf_pool)
{
    struct rte_eth_conf port_conf = {};
    int ret = rte_eth_dev_configure(port, 1, 1, &port_conf);
    if (ret < 0)
        return ret;

    ret = rte_eth_rx_queue_setup(port, 0, 1024, rte_eth_dev_socket_id(port), NULL, mbuf_pool);
    if (ret < 0)
        return ret;

    ret = rte_eth_tx_queue_setup(port, 0, 1024, rte_eth_dev_socket_id(port), NULL);
    if (ret < 0)
        return ret;

    ret = rte_eth_dev_start(port);
    if (ret < 0)
        return ret;

    rte_eth_promiscuous_enable(port);
    return 0;
}

void flush_rx(uint16_t port_id)
{
    struct rte_mbuf *bufs[BURST_SIZE];
    while (true)
    {
        uint16_t nb = rte_eth_rx_burst(port_id, 0, bufs, BURST_SIZE);
        if (nb == 0)
            break;
        for (uint16_t i = 0; i < nb; ++i)
            rte_pktmbuf_free(bufs[i]);
    }
    std::cout << "Flushed RX ring\n";
}

void rx_loop(uint16_t port_id, int lcore_id, struct rte_mempool *mbuf_pool)
{
    // Pin thread (optional, uncomment if Linux/Linux scheduler interferes)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(lcore_id, &cpuset);
    pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);

    uint64_t packets_received = 0, packets_dropped = 0;

    while (!force_quit.load())
    {
        struct rte_mbuf *bufs[BURST_SIZE];
        uint16_t nb_rx = rte_eth_rx_burst(port_id, 0, bufs, BURST_SIZE);

        if (nb_rx > 0)
        {
            // std::cout<<"no_of_packets"<<nb_rx<<std::endl;
            for (uint16_t i = 0; i < nb_rx; ++i)
            {
                struct rte_mbuf *m = bufs[i];
                char *pkt_data = rte_pktmbuf_mtod(m, char *);

                constexpr size_t eth_hdr_len = sizeof(rte_ether_hdr);
                auto *eth_hdr = (rte_ether_hdr *)pkt_data;
                if (rte_pktmbuf_pkt_len(m) >= eth_hdr_len + sizeof(MyProto))
                {
                    // if (eth_hdr->ether_type == rte_cpu_to_be_16(RTE_ETHER_TYPE_IPV4))
                    //{
                    MyProto *proto = (MyProto *)(pkt_data + eth_hdr_len);
                    uint32_t msg_type = rte_be_to_cpu_32(proto->message_type);
                    uint64_t seq_no = rte_be_to_cpu_64(proto->seq_no);

                    // Print message every 100K packets for flow control
                    if ((packets_received % 1) == 0)
                    {
                        std::cout << "Core " << lcore_id << " received msg type " << msg_type
                                  << " seq " << seq_no << ": " << proto->message << std::endl;
                    }

                    packets_received++;
                    //}
                }
                else
                {
                    packets_dropped++;
                    std::cerr << "Packet too short on core " << lcore_id << "\n";
                }

                rte_pktmbuf_free(m);
            }
        }
        // Optionally, sleep a bit to reduce CPU usage
        rte_delay_us_block(100);
    }

    std::cout << "Core " << lcore_id << " received " << packets_received
              << " packets, dropped " << packets_dropped << std::endl;
}

int main(int argc, char **argv)
{
    int ret;
    uint16_t port_id = 0;
    struct rte_mempool *mbuf_pool;

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    ret = rte_eal_init(argc, argv);
    if (ret < 0)
    {
        std::cerr << "Error with EAL init\n";
        return -1;
    }
    argc -= ret;
    argv += ret;

    mbuf_pool = rte_pktmbuf_pool_create("MBUF_POOL", NUM_MBUFS,
                                        MBUF_CACHE_SIZE, 0,
                                        RTE_MBUF_DEFAULT_BUF_SIZE,
                                        rte_socket_id());
    if (mbuf_pool == nullptr)
    {
        std::cerr << "Cannot create mbuf pool\n";
        return -1;
    }

    if (port_init(port_id, mbuf_pool) < 0)
    {
        std::cerr << "Cannot init port " << port_id << "\n";
        return -1;
    }

    const unsigned int max_lcores = rte_lcore_count();

    std::vector<std::thread> workers;
    unsigned int lcore_id = 1; // skip main core 0

    std::cout << "Starting RX on cores:\n";

    // flush_rx(port_id);

    for (unsigned int i = 0; i < 1; ++i)
    {
        std::cout << "  Core " << lcore_id << "\n";
        workers.emplace_back(rx_loop, port_id, lcore_id, mbuf_pool);
        lcore_id++;
    }

    struct rte_eth_link link;
    while (true)
    {

        rte_eth_link_get_nowait(port_id, &link);
        if (link.link_status == RTE_ETH_LINK_UP)
        {
            break;
        }
        std::cout << "\rLink is DOWN, waiting..." << std::flush;
    }
    std::cout << std::endl
              << "Link is UP, speed: " << link.link_speed << "Mbps\n";

    // Wait for ctrl+c
    while (!force_quit.load())
    {
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }

    for (auto &t : workers)
    {
        if (t.joinable())
            t.join();
    }

    rte_eth_dev_stop(port_id);
    rte_eth_dev_close(port_id);

    std::cout << "Receiver exiting\n";
    return 0;
}
