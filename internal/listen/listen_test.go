package listen

import (
	"flag"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func parse(t *testing.T, args ...string) (Host, error) {
	t.Helper()
	var host Host
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Var(&host, "host", Usage)
	err := flags.Parse(args)
	return host, err
}

func TestHostAcceptsOneAddress(t *testing.T) {
	for _, test := range []struct {
		args         []string
		text, origin string
	}{
		{nil, "", "http://localhost:4100"},
		{[]string{"-host", "127.0.0.1"}, "127.0.0.1", "http://127.0.0.1:4100"},
		{[]string{"-host", "192.0.2.7"}, "192.0.2.7", "http://192.0.2.7:4100"},
		{[]string{"-host", "::1"}, "::1", "http://[::1]:4100"},
		{[]string{"-host", "fe80::1%en0"}, "fe80::1%en0", "http://[fe80::1%25en0]:4100"},
		{[]string{"-host", "::ffff:127.0.0.1"}, "127.0.0.1", "http://127.0.0.1:4100"},
	} {
		host, err := parse(t, test.args...)
		require.NoError(t, err, test.args)
		require.Equal(t, test.text, host.String())
		require.Equal(t, test.origin, host.Origin(4100))
	}
}

func TestHostRefusesWhatIsNotOneAddress(t *testing.T) {
	for text, message := range map[string]string{
		"":               "must be an IP address",
		"localhost":      "must be an IP address",
		"[::1]":          "must be an IP address",
		"127.0.0.1:4100": "must be an IP address",
		"0.0.0.0":        "leave the flag out",
		"::":             "leave the flag out",
		"::ffff:0.0.0.0": "leave the flag out",
	} {
		host, err := parse(t, "-host", text)
		require.ErrorContains(t, err, message, text)
		require.False(t, host.IsSet(), text)
	}
}

func TestListenBindsExactlyTheHost(t *testing.T) {
	for _, text := range []string{"127.0.0.1", "::1"} {
		t.Run(text, func(t *testing.T) {
			if probe, err := net.Listen("tcp", net.JoinHostPort(text, "0")); err != nil {
				t.Skipf("this machine has no %s: %v", text, err)
			} else {
				require.NoError(t, probe.Close())
			}
			host, err := parse(t, "-host", text)
			require.NoError(t, err)
			listener, err := host.Listen(0)
			require.NoError(t, err)
			defer listener.Close()
			address := listener.Addr().(*net.TCPAddr)
			require.Equal(t, text, address.IP.String())
			require.NotZero(t, address.Port)
		})
	}
}

func TestListenWithoutAHostBindsEveryAddress(t *testing.T) {
	listener, err := Host{}.Listen(0)
	require.NoError(t, err)
	defer listener.Close()
	require.True(t, listener.Addr().(*net.TCPAddr).IP.IsUnspecified())
}

// On macOS a listener on every address can take a port that another program
// holds on 127.0.0.1, and that program then receives the requests.
func TestListenRefusesAPortHeldOnTheHost(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer held.Close()
	_, err = Loopback.Listen(held.Addr().(*net.TCPAddr).Port)
	require.ErrorIs(t, err, syscall.EADDRINUSE)
}
