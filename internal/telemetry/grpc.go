package telemetry

import (
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

func TraceClient(provider trace.TracerProvider, method string) grpc.DialOption {
	if provider == nil {
		return grpc.EmptyDialOption{}
	}

	return grpc.WithStatsHandler(otelgrpc.NewClientHandler(rpcOptions(provider, method)...))
}

func TraceServer(provider trace.TracerProvider, method string) grpc.ServerOption {
	if provider == nil {
		return grpc.EmptyServerOption{}
	}

	return grpc.StatsHandler(otelgrpc.NewServerHandler(rpcOptions(provider, method)...))
}

func rpcOptions(provider trace.TracerProvider, method string) []otelgrpc.Option {
	return []otelgrpc.Option{
		otelgrpc.WithTracerProvider(provider),
		otelgrpc.WithPropagators(propagation.TraceContext{}),
		otelgrpc.WithFilter(func(info *stats.RPCTagInfo) bool {
			return info.FullMethodName == method
		}),
	}
}
