package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/raft-kv/kvclient"
	"github.com/raft-kv/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	serverAddr := flag.String("addr", "localhost:8001", "Server address in host:port format")
	serverAddrs := flag.String("addrs", "", "Comma-separated cluster addresses for automatic leader-failover retries")
	clientID := flag.String("client-id", "", "Optional unique client ID for write deduplication")
	timeout := flag.Duration("timeout", 10*time.Second, "Overall request timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := args[0]

	var addrs []string
	if *serverAddrs != "" {
		for _, a := range strings.Split(*serverAddrs, ",") {
			a = strings.TrimSpace(a)
			if a != "" {
				addrs = append(addrs, a)
			}
		}
	} else {
		addrs = []string{*serverAddr}
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch cmd {
	case "put":
		if len(args) < 3 {
			log.Fatalf("Error: 'put' command requires a value. Usage: put <key> <value>")
		}
		cli, err := kvclient.New(addrs, *clientID)
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer cli.Close()

		if err := cli.Put(ctx, args[1], args[2]); err != nil {
			log.Fatalf("could not put: %v", err)
		}
		fmt.Printf("Put Success: true, Message: Key successfully replicated and applied\n")

	case "get":
		cli, err := kvclient.New(addrs, *clientID)
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer cli.Close()

		val, found, err := cli.Get(ctx, args[1])
		if err != nil {
			log.Fatalf("could not get: %v", err)
		}
		if found {
			fmt.Printf("Get Found: true, Value: %s\n", val)
		} else {
			fmt.Printf("Get Found: false, Message: Key not found\n")
		}

	case "delete":
		cli, err := kvclient.New(addrs, *clientID)
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer cli.Close()

		if err := cli.Delete(ctx, args[1]); err != nil {
			log.Fatalf("could not delete: %v", err)
		}
		fmt.Printf("Delete Success: true, Message: Key successfully replicated and applied\n")

	case "requestvote":
		if len(args) < 3 {
			log.Fatalf("Error: 'requestvote' command requires candidateId and term. Usage: requestvote <candidateId> <term>")
		}
		candidateId, err := strconv.Atoi(args[1])
		if err != nil {
			log.Fatalf("invalid candidateId: %v", err)
		}
		term, err := strconv.Atoi(args[2])
		if err != nil {
			log.Fatalf("invalid term: %v", err)
		}
		conn, err := grpc.NewClient(addrs[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer conn.Close()
		c := pb.NewRaftServiceClient(conn)
		res, err := c.RequestVote(ctx, &pb.RequestVoteArgs{
			CandidateId: int32(candidateId),
			Term:        int32(term),
		})
		if err != nil {
			log.Fatalf("could not call RequestVote: %v", err)
		}
		fmt.Printf("RequestVote Reply - Term: %d, VoteGranted: %v\n", res.Term, res.VoteGranted)

	case "appendentries":
		if len(args) < 3 {
			log.Fatalf("Error: 'appendentries' command requires leaderId and term. Usage: appendentries <leaderId> <term>")
		}
		leaderId, err := strconv.Atoi(args[1])
		if err != nil {
			log.Fatalf("invalid leaderId: %v", err)
		}
		term, err := strconv.Atoi(args[2])
		if err != nil {
			log.Fatalf("invalid term: %v", err)
		}
		conn, err := grpc.NewClient(addrs[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("did not connect: %v", err)
		}
		defer conn.Close()
		c := pb.NewRaftServiceClient(conn)
		res, err := c.AppendEntries(ctx, &pb.AppendEntriesArgs{
			LeaderId: int32(leaderId),
			Term:     int32(term),
		})
		if err != nil {
			log.Fatalf("could not call AppendEntries: %v", err)
		}
		fmt.Printf("AppendEntries Reply - Term: %d, Success: %v\n", res.Term, res.Success)

	default:
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  client [options] put <key> <value>")
	fmt.Println("  client [options] get <key>")
	fmt.Println("  client [options] delete <key>")
	fmt.Println("  client [options] requestvote <candidateId> <term>")
	fmt.Println("  client [options] appendentries <leaderId> <term>")
	fmt.Println("Options:")
	flag.PrintDefaults()
}
