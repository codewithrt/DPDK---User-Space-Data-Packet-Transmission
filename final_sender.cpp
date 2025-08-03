#include <iostream>
#include <cstring>
#include <vector>
#include <csignal>
#include <atomic>
#include <thread>

extern "C"
{
#include <rte_common.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_ether.h>
#include <rte_cycles.h>
#include <rte_lcore.h>
#include <rte_malloc.h>
#include <rte_byteorder.h>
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

// Helper function to setup Ethernet device: one RX and one TX queue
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

    // Use realistic MAC addresses here
    uint8_t dest_mac_bytes[6] = {0x04, 0x7c, 0x16, 0x6d, 0xcd, 0xae};
    rte_ether_addr dest_mac;
    std::memcpy(&dest_mac.addr_bytes, dest_mac_bytes, 6);

    rte_ether_addr src_mac;
    if (rte_eth_macaddr_get(0, &src_mac) == 0)
    {
        std::cout << "Mac address fetched successfully" << std::endl;
    }
    else
    {
        std::cerr << "Cannot get src mac address" << "\n";
        return -1;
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

    uint64_t seq = 0;
    uint64_t packets_sent = 0;
    uint64_t send_failures = 0;
    rte_delay_ms(200);
    std::cout << "Starting sender packet loop\n";

    while (!force_quit.load())
    {
        struct rte_mbuf *pkt = rte_pktmbuf_alloc(mbuf_pool);
        if (!pkt)
        {
            std::cerr << "Failed to allocate mbuf\n";
            send_failures++;
            continue;
        }

        char *pkt_data = rte_pktmbuf_mtod(pkt, char *);
        std::memset(pkt_data, 0, pkt->buf_len);
        std::memset(pkt_data, 0, RTE_MBUF_DEFAULT_BUF_SIZE);
        auto *eth_hdr = (rte_ether_hdr *)pkt_data;

        // Ethernet header
        rte_ether_addr_copy(&dest_mac, &eth_hdr->dst_addr);
        rte_ether_addr_copy(&src_mac, &eth_hdr->src_addr);
        eth_hdr->ether_type = rte_cpu_to_be_16(RTE_ETHER_TYPE_IPV4);

        // Payload: custom protocol
        MyProto *proto = (MyProto *)(pkt_data + sizeof(rte_ether_hdr));
        proto->message_type = rte_cpu_to_be_32(1); // e.g., message type 1 = data
        proto->seq_no = rte_cpu_to_be_64(seq);
        std::snprintf(proto->message, sizeof(proto->message), "Hello sequence %" PRIu64, seq);

        size_t pkt_size = sizeof(rte_ether_hdr) + sizeof(MyProto);
        pkt->data_len = pkt_size;
        pkt->pkt_len = pkt_size;

        uint16_t nb_tx = rte_eth_tx_burst(port_id, 0, &pkt, 1);
        if (nb_tx < 1)
        {
            rte_pktmbuf_free(pkt);
            send_failures++;
        }
        else
        {
            packets_sent++;
            seq++;
        }
        if (packets_sent % 10 == 0)
        {
            struct rte_eth_stats stats;
            int ret = rte_eth_stats_get(port_id, &stats);
            if (ret == 0)
            {
                std::cout << "=== NIC Statistics for Port " << port_id << " ===\n";
                std::cout << "IPackets (Received): " << stats.ipackets << "\n";
                std::cout << "OPackets (Sent):     " << stats.opackets << "\n";
                std::cout << "IBytes (RX bytes):   " << stats.ibytes << "\n";
                std::cout << "OBytes (TX bytes):   " << stats.obytes << "\n";
                std::cout << "IMissed (RX drops):  " << stats.imissed << "\n";
                std::cout << "OErrors (TX errors): " << stats.oerrors << "\n";
                std::cout << "RXNoMBuf:            " << stats.rx_nombuf << "\n";
            }
            else
            {
                std::cerr << "Failed to get port stats for port " << port_id << "\n";
            }
        }

        // Simple stats every 1M packets
        if (packets_sent % 100 == 0)
        {
            std::cout << "Packets sent: " << packets_sent << " | with sequence: " << seq
                      << " | send failures: " << send_failures << std::endl;
        }

        // Sleep 10 ms to limit load (adjust as needed)
        rte_delay_us_block(10000);
    }

    // Cleanup
    rte_eth_dev_stop(port_id);
    rte_eth_dev_close(port_id);
    std::cout << "Sender exiting\n";
    return 0;
}
