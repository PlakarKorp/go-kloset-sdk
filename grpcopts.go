package sdk

import "google.golang.org/grpc"

// grpcBuffer sizes the server's read and write buffers and flow-control
// windows. gRPC's defaults (32 KiB buffers, a 64 KiB initial window) suit
// networks; over the local pipe to plakar they cost a system call and a
// flow-control round trip every few tens of KiB of file data.
const grpcBuffer = 1 << 20

func serverOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.WriteBufferSize(grpcBuffer),
		grpc.ReadBufferSize(grpcBuffer),
		grpc.InitialWindowSize(4 * grpcBuffer),
		grpc.InitialConnWindowSize(4 * grpcBuffer),
	}
}
