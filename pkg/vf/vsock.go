package vf

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"strconv"

	"github.com/inetaf/tcpproxy"
)

// relayBufSize is the buffer size used for proxying data between
// vsock and Unix socket connections. The default io.Copy uses 32KB
// which causes excessive context switches for large tensor transfers.
// 1MB significantly reduces overhead for RPC GPU workloads.
const relayBufSize = 1024 * 1024 // 1 MB

// bufferedDialProxy is a replacement for tcpproxy.DialProxy that uses
// larger buffers for data relay via io.CopyBuffer instead of io.Copy.
type bufferedDialProxy struct {
	Addr        string
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
}

func (dp *bufferedDialProxy) HandleConn(src net.Conn) {
	ctx := context.Background()
	dst, err := dp.DialContext(ctx, "tcp", dp.Addr)
	if err != nil {
		log.Printf("bufferedDialProxy: dial %s failed: %v", dp.Addr, err)
		src.Close()
		return
	}
	defer dst.Close()
	defer src.Close()

	errc := make(chan error, 2)
	go bufferedProxyCopy(errc, dst, src)
	go bufferedProxyCopy(errc, src, dst)
	<-errc
	<-errc
}

func bufferedProxyCopy(errc chan<- error, dst, src net.Conn) {
	buf := make([]byte, relayBufSize)
	_, err := io.CopyBuffer(dst, src, buf)
	errc <- err
}

func ExposeVsock(vm *VirtualMachine, port uint32, vsockPath string, listen bool) (io.Closer, error) {
	if listen {
		return listenVsock(vm, port, vsockPath)
	}
	return connectVsock(vm, port, vsockPath)
}

func ConnectVsockSync(vm *VirtualMachine, port uint32) (net.Conn, error) {
	socketDevices := vm.SocketDevices()
	if len(socketDevices) != 1 {
		return nil, fmt.Errorf("VM has too many/not enough virtio-vsock devices (%d)", len(socketDevices))
	}
	vsockDevice := socketDevices[0]

	conn, err := vsockDevice.Connect(port)
	if err != nil {
		// we can't `return vsockDevice.Connect()` directly, see https://go.dev/doc/faq#nil_error
		// checking the return value for nil won't work as expected if we don't do this
		return nil, err
	}
	return conn, nil
}

// connectVsock proxies connections from a host unix socket to a vsock port
// This allows the host to initiate connections to the guest over vsock
func connectVsock(vm *VirtualMachine, port uint32, vsockPath string) (io.Closer, error) {
	var proxy tcpproxy.Proxy
	// listen for connections on the host unix socket
	proxy.ListenFunc = func(_, laddr string) (net.Listener, error) {
		parsed, err := url.Parse(laddr)
		if err != nil {
			return nil, err
		}
		switch parsed.Scheme {
		case "unix":
			addr := net.UnixAddr{Net: "unix", Name: parsed.EscapedPath()}
			return net.ListenUnix("unix", &addr)
		default:
			return nil, fmt.Errorf("unexpected scheme '%s'", parsed.Scheme)
		}
	}

	proxy.AddRoute(fmt.Sprintf("unix://:%s", vsockPath), &bufferedDialProxy{
		Addr: fmt.Sprintf("vsock:%d", port),
		// when there's a connection to the unix socket listener, connect to the specified vsock port
		DialContext: func(_ context.Context, _, addr string) (conn net.Conn, e error) {
			parsed, err := url.Parse(addr)
			if err != nil {
				return nil, err
			}
			switch parsed.Scheme {
			case "vsock":
				return ConnectVsockSync(vm, port)
			default:
				return nil, fmt.Errorf("unexpected scheme '%s'", parsed.Scheme)
			}
		},
	})
	return &proxy, proxy.Start()
}

// listenVsock proxies connections from a vsock port to a host unix socket.
// This allows the guest to initiate connections to the host over vsock
func listenVsock(vm *VirtualMachine, port uint32, vsockPath string) (io.Closer, error) {
	var proxy tcpproxy.Proxy
	// listen for connections on the vsock port
	proxy.ListenFunc = func(_, laddr string) (net.Listener, error) {
		parsed, err := url.Parse(laddr)
		if err != nil {
			return nil, err
		}
		switch parsed.Scheme {
		case "vsock":
			port, err := strconv.ParseUint(parsed.Port(), 10, 32)
			if err != nil {
				return nil, err
			}
			socketDevices := vm.SocketDevices()
			if len(socketDevices) != 1 {
				return nil, fmt.Errorf("VM has too many/not enough virtio-vsock devices (%d)", len(socketDevices))
			}
			return socketDevices[0].Listen(uint32(port))
		default:
			return nil, fmt.Errorf("unexpected scheme '%s'", parsed.Scheme)
		}
	}

	proxy.AddRoute(fmt.Sprintf("vsock://:%d", port), &bufferedDialProxy{
		Addr: fmt.Sprintf("unix:%s", vsockPath),
		// when there's a connection to the vsock listener, connect to the provided unix socket
		DialContext: func(ctx context.Context, _, addr string) (conn net.Conn, e error) {
			parsed, err := url.Parse(addr)
			if err != nil {
				return nil, err
			}
			switch parsed.Scheme {
			case "unix":
				var d net.Dialer
				return d.DialContext(ctx, parsed.Scheme, parsed.Path)
			default:
				return nil, fmt.Errorf("unexpected scheme '%s'", parsed.Scheme)
			}
		},
	})

	return &proxy, proxy.Start()
}
