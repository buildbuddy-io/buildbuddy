package redisutil_test

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/redisutil"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/go-redis/redis/v8"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// noExpiration is a duration constant used to indicate to redis that a value
	// should not expire.
	noExpiration time.Duration = 0
)

func TestCommandInfoParserExtendedReply(t *testing.T) {
	commandFields := []string{
		"$4\r\nhset\r\n",
		":-4\r\n",
		"*1\r\n$5\r\nwrite\r\n",
		":1\r\n",
		":1\r\n",
		":1\r\n",
		"*1\r\n$5\r\nwrite\r\n",
		"*1\r\n$8\r\nreadonly\r\n",
		"*1\r\n*2\r\n$5\r\nbegin\r\n:1\r\n",
		"*0\r\n",
		"+future-metadata\r\n",
	}

	for _, fieldCount := range []int{10, 11} {
		t.Run(fmt.Sprintf("%d fields", fieldCount), func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			serverErr := make(chan error, 1)
			go func() {
				defer serverConn.Close()
				rd := bufio.NewReader(serverConn)
				for _, want := range []string{"*1\r\n", "$7\r\n", "command\r\n"} {
					got, err := rd.ReadString('\n')
					if err != nil {
						serverErr <- err
						return
					}
					if got != want {
						serverErr <- fmt.Errorf("got request line %q, want %q", got, want)
						return
					}
				}
				reply := fmt.Sprintf("*1\r\n*%d\r\n%s", fieldCount, strings.Join(commandFields[:fieldCount], ""))
				_, err := fmt.Fprint(serverConn, reply)
				serverErr <- err
			}()

			client := redis.NewClient(&redis.Options{
				Addr: "unused",
				Dialer: func(context.Context, string, string) (net.Conn, error) {
					return clientConn, nil
				},
			})
			t.Cleanup(func() { require.NoError(t, client.Close()) })

			info, err := client.Command(t.Context()).Result()
			require.NoError(t, err)
			require.NoError(t, <-serverErr)
			require.Contains(t, info, "hset")
			require.Equal(t, int8(1), info["hset"].FirstKeyPos)
			require.Equal(t, int8(1), info["hset"].LastKeyPos)
			require.Equal(t, int8(1), info["hset"].StepCount)
		})
	}
}

func genOptions(scheme, user, password, addr, database string) *redis.Options {
	if scheme != "redis" && scheme != "rediss" && scheme != "unix" {
		return nil
	}
	if addr == "" {
		return &redis.Options{}
	}
	database_num, err := strconv.Atoi(database)
	if database != "" && err != nil {
		return &redis.Options{}
	}
	network := "unix"
	var tls_config *tls.Config
	if strings.HasPrefix(scheme, "redis") {
		network = "tcp"
		if host, port, err := net.SplitHostPort(addr); err == nil {
			if host == "" {
				host = "localhost"
			}
			if port == "" {
				port = "6379"
			}
			addr = net.JoinHostPort(host, port)
			if scheme == "rediss" {
				tls_config = &tls.Config{ServerName: host}
			}
		} else {
			return &redis.Options{}
		}
	}
	return &redis.Options{
		Network:   network,
		Username:  user,
		Password:  password,
		Addr:      addr,
		DB:        database_num,
		TLSConfig: tls_config,
	}
}

func genURI(scheme, user, password, addr, database string) string {
	if scheme != "redis" && scheme != "rediss" && scheme != "unix" {
		return ""
	}
	at := ""
	if user != "" {
		at = "@"
	}
	if password != "" {
		password = ":" + password
		at = "@"
	}

	hostport := ""
	path := ""
	query := ""
	if scheme == "unix" {
		path = addr
		if database != "" {
			query = "?db=" + database
		}
	}

	if strings.HasPrefix(scheme, "redis") {
		if host, port, err := net.SplitHostPort(addr); err == nil {
			if port != "" {
				hostport = net.JoinHostPort(host, port)
			} else if strings.Contains(host, ":") {
				// Keep the trailing ":" so go-redis can default the port without
				// double-bracketing IPv6 hosts.
				hostport = net.JoinHostPort(host, port)
			} else {
				hostport = host
			}
		} else {
			return ""
		}
		if database != "" {
			path = "/" + database
		}
	}

	return fmt.Sprintf(
		"%s://%s%s%s%s%s%s",
		scheme,
		user,
		password,
		at,
		hostport,
		path,
		query,
	)
}

func genRedisURIOptionsMap(schemes, users, passwords, hostnames, ports, databases []string) map[string]*redis.Options {
	product := make(map[string]*redis.Options)
	for _, scheme := range schemes {
		for _, user := range users {
			for _, password := range passwords {
				for _, hostname := range hostnames {
					for _, port := range ports {
						for _, db := range databases {
							uri := genURI(
								scheme,
								user,
								password,
								net.JoinHostPort(hostname, port),
								db,
							)
							product[uri] =
								genOptions(
									scheme,
									user,
									password,
									net.JoinHostPort(hostname, port),
									db,
								)
						}
					}
				}
			}
		}
	}
	return product
}

func genUnixURIOptionsMap(users, passwords, socket_paths, databases []string) map[string]*redis.Options {
	product := make(map[string]*redis.Options)
	for _, user := range users {
		for _, password := range passwords {
			for _, socket_path := range socket_paths {
				for _, database := range databases {
					uri := genURI(
						"unix",
						user,
						password,
						socket_path,
						database,
					)
					product[uri] = genOptions(
						"unix",
						user,
						password,
						socket_path,
						database,
					)
				}
			}
		}
	}
	return product
}

func assertOptionsEqual(
	t *testing.T,
	opt1 *redis.Options,
	opt2 *redis.Options,
	target string,
	error_msg string,
) {
	ignore_opts := cmpopts.IgnoreFields(
		redis.Options{},
		"readOnly",
		"TLSConfig.mutex",
		"TLSConfig.sessionTicketKeys",
		"TLSConfig.autoSessionTicketKeys",
	)
	if !cmp.Equal(
		opt1,
		opt2,
		ignore_opts,
	) {
		t.Errorf(
			"%s\nFailing string: %s\nDiff:\n%s",
			error_msg,
			target,
			cmp.Diff(
				opt1,
				opt2,
				ignore_opts,
			),
		)
	}
}

func TestTargetToOptionsWithoutRedisConnectionURI(t *testing.T) {

	targets := []string{
		"",
		":",
		":6379",
		"hostname:6379",
		"redis.example.com:90",
		"redis",
		"redis:100",
		"rediss",
		"rediss:100",
		"http://tam",
	}

	for _, target := range targets {
		assertOptionsEqual(
			t,
			&redis.Options{Addr: target},
			redisutil.TargetToOptions(target),
			target,
			"Non-redis URI strings should produce "+
				"options containing only an Addr with that "+
				"string.",
		)
	}
}

func TestTargetToOptionsWithConnectionURI(t *testing.T) {

	test_map := func(target_option_map map[string]*redis.Options) {
		for target, opt := range target_option_map {
			test_opt := redisutil.TargetToOptions(target)
			assertOptionsEqual(
				t,
				opt,
				test_opt,
				target,
				"Connection URI string did "+
					"not match expectation.",
			)
		}
	}

	redis_targets_with_options := genRedisURIOptionsMap(
		[]string{"redis", "rediss"},
		[]string{"", "user", "redis"},
		[]string{"", "password", "hunter2"},
		[]string{"", "remotehost", "redis.example.com", "::1"},
		[]string{"", "1000", "5", "6379"},
		[]string{"", "0", "5", "500", "100/2", "200.1", "bad", "05a"},
	)
	test_map(redis_targets_with_options)

	unix_targets_with_options := genUnixURIOptionsMap(
		[]string{"", "user", "redis"},
		[]string{"", "password", "hunter2"},
		[]string{"", "/", "/path", "/path/to", "/path/to/socket"},
		[]string{"", "0", "5", "500", "100/2", "200.1", "bad", "05a"},
	)
	test_map(unix_targets_with_options)

	empty := &redis.Options{}
	bad_targets_with_options := map[string]*redis.Options{
		"redis://u:p@h:2/9?jam=tam":        empty,
		"rediss://u:p@h:2?database=0":      empty,
		"rediss://u@h:2/0?password=pw":     empty,
		"rediss://u:p@::1?database=0":      empty,
		"rediss://u@[::1]:5/0?password=pw": empty,
	}
	test_map(bad_targets_with_options)

}

func TestCommandBuffer(t *testing.T) {
	addr := testredis.Start(t).Target
	rdb := redis.NewClient(redisutil.TargetToOptions(addr))
	ctx := context.Background()

	buf := redisutil.NewCommandBuffer(rdb)

	err := buf.Set(ctx, "key1", "val1", noExpiration)
	require.NoError(t, err)
	err = buf.Set(ctx, "key1", "val1_override", noExpiration)
	require.NoError(t, err)
	err = buf.Set(ctx, "key2", "val2", noExpiration)
	require.NoError(t, err)

	err = buf.HIncrBy(ctx, "hash1", "h1_field1", 1)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash1", "h1_field1", 10)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash1", "h1_field2", 100)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash2", "h2_field1", 1000)
	require.NoError(t, err)

	err = buf.IncrBy(ctx, "counter1", 1)
	require.NoError(t, err)
	err = buf.IncrBy(ctx, "counter1", 10)
	require.NoError(t, err)
	err = buf.IncrBy(ctx, "counter2", 100)
	require.NoError(t, err)

	err = buf.SAdd(ctx, "set1", "1", "2")
	require.NoError(t, err)
	err = buf.SAdd(ctx, "set1", 2, 3)
	require.NoError(t, err)
	err = buf.SAdd(ctx, "set2", "1")
	require.NoError(t, err)

	err = buf.RPush(ctx, "list1", "1", "2")
	require.NoError(t, err)
	err = buf.RPush(ctx, "list1", "3")
	require.NoError(t, err)
	err = buf.RPush(ctx, "list2", "A")
	require.NoError(t, err)

	// Push 3 values to list3, then truncate it to its first 2 values.
	err = buf.RPush(ctx, "list3", "1", "2", "3")
	require.NoError(t, err)
	err = buf.LTruncate(ctx, "list3", 2)
	require.NoError(t, err)

	// Create 2 keys that don't expire (initially).
	_, err = rdb.Set(ctx, "expiring1", "value1", 0).Result()
	require.NoError(t, err)
	_, err = rdb.Set(ctx, "expiring2", "value2", 0).Result()
	require.NoError(t, err)
	// Now add 2 EXPIRE commands to the buffer: the first key should expire
	// immediately but the second should expire long after the test completes.
	err = buf.Expire(ctx, "expiring1", 0)
	require.NoError(t, err)
	err = buf.Expire(ctx, "expiring2", 24*time.Hour)
	require.NoError(t, err)

	// Flush all buffered values.
	err = buf.Flush(ctx)
	require.NoError(t, err)

	// Assert Redis has the values we're expecting.

	val1, err := rdb.Get(ctx, "key1").Result()
	require.NoError(t, err)
	assert.Equal(t, "val1_override", val1)
	val2, err := rdb.Get(ctx, "key2").Result()
	require.NoError(t, err)
	assert.Equal(t, "val2", val2)

	h1, err := rdb.HGetAll(ctx, "hash1").Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"h1_field1": "11",
		"h1_field2": "100",
	}, h1, "HIncrBy not working as expected")
	h2, err := rdb.HGetAll(ctx, "hash2").Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"h2_field1": "1000",
	}, h2, "HIncrBy not working as expected")

	c1, err := rdb.Get(ctx, "counter1").Result()
	require.NoError(t, err)
	assert.Equal(t, "11", c1, "IncrBy not working as expected")
	c2, err := rdb.Get(ctx, "counter2").Result()
	require.NoError(t, err)
	assert.Equal(t, "100", c2, "IncrBy not working as expected")

	s1, err := rdb.SMembers(ctx, "set1").Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"1", "2", "3"}, s1, "SAdd not working as expected")
	s2, err := rdb.SMembers(ctx, "set2").Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"1"}, s2, "SAdd not working as expected")

	list1, err := rdb.LRange(ctx, "list1", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"1", "2", "3"}, list1)
	list2, err := rdb.LRange(ctx, "list2", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"A"}, list2)
	list3, err := rdb.LRange(ctx, "list3", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"1", "2"}, list3)

	_, err = rdb.Get(ctx, "expiring1").Result()
	assert.Equal(t, redis.Nil, err)
	e2, err := rdb.Get(ctx, "expiring2").Result()
	require.NoError(t, err)
	assert.Equal(t, "value2", e2)
}

func TestCommandBuffer_PostShutdown(t *testing.T) {
	addr := testredis.Start(t).Target
	rdb := redis.NewClient(redisutil.TargetToOptions(addr))
	ctx := context.Background()

	buf := redisutil.NewCommandBuffer(rdb)

	// Start the background flush then immediately stop it, which puts the buffer
	// into a state where all new commands get forwarded directly to Redis.
	buf.StartPeriodicFlush(ctx)
	err := buf.StopPeriodicFlush(ctx)
	require.NoError(t, err)

	err = buf.HIncrBy(ctx, "hash1", "h1_field1", 1)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash1", "h1_field1", 10)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash1", "h1_field2", 100)
	require.NoError(t, err)
	err = buf.HIncrBy(ctx, "hash2", "h2_field1", 1000)
	require.NoError(t, err)

	err = buf.IncrBy(ctx, "counter1", 1)
	require.NoError(t, err)
	err = buf.IncrBy(ctx, "counter1", 10)
	require.NoError(t, err)
	err = buf.IncrBy(ctx, "counter2", 100)
	require.NoError(t, err)

	err = buf.SAdd(ctx, "set1", "1", "2")
	require.NoError(t, err)
	err = buf.SAdd(ctx, "set1", 2, 3)
	require.NoError(t, err)
	err = buf.SAdd(ctx, "set2", "1")
	require.NoError(t, err)

	err = buf.RPush(ctx, "list1", "1", "2", "3")
	require.NoError(t, err)
	err = buf.LTruncate(ctx, "list1", 2)
	require.NoError(t, err)

	// Create 2 keys that don't expire (initially).
	_, err = rdb.Set(ctx, "expiring1", "value1", 0).Result()
	require.NoError(t, err)
	_, err = rdb.Set(ctx, "expiring2", "value2", 0).Result()
	require.NoError(t, err)
	// Now add 2 EXPIRE commands to the buffer: the first key should expire
	// immediately but the second should expire long after the test completes.
	err = buf.Expire(ctx, "expiring1", 0)
	require.NoError(t, err)
	err = buf.Expire(ctx, "expiring2", 24*time.Hour)
	require.NoError(t, err)

	// Note: No need to flush, since all commands should have gone directly to
	// Redis.

	// Assert Redis has the values we're expecting.
	h1, err := rdb.HGetAll(ctx, "hash1").Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"h1_field1": "11",
		"h1_field2": "100",
	}, h1, "HIncrBy not working as expected")
	h2, err := rdb.HGetAll(ctx, "hash2").Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"h2_field1": "1000",
	}, h2, "HIncrBy not working as expected")

	c1, err := rdb.Get(ctx, "counter1").Result()
	require.NoError(t, err)
	assert.Equal(t, "11", c1, "IncrBy not working as expected")
	c2, err := rdb.Get(ctx, "counter2").Result()
	require.NoError(t, err)
	assert.Equal(t, "100", c2, "IncrBy not working as expected")

	s1, err := rdb.SMembers(ctx, "set1").Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"1", "2", "3"}, s1, "SAdd not working as expected")
	s2, err := rdb.SMembers(ctx, "set2").Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"1"}, s2, "SAdd not working as expected")

	list1, err := rdb.LRange(ctx, "list1", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"1", "2"}, list1)

	_, err = rdb.Get(ctx, "expiring1").Result()
	assert.Equal(t, redis.Nil, err)
	e2, err := rdb.Get(ctx, "expiring2").Result()
	require.NoError(t, err)
	assert.Equal(t, "value2", e2)
}

func TestWeakLock(t *testing.T) {
	ctx := context.Background()
	addr := testredis.Start(t).Target
	rdb := redis.NewClient(redisutil.TargetToOptions(addr))
	const oneYear = 365 * 24 * time.Hour
	lock1App1, err := redisutil.NewWeakLock(rdb, "lock1", oneYear)
	require.NoError(t, err)
	lock1App2, err := redisutil.NewWeakLock(rdb, "lock1", oneYear)
	require.NoError(t, err)
	lock2App2, err := redisutil.NewWeakLock(rdb, "lock2", oneYear)
	require.NoError(t, err)

	// lock1 is not yet held, so app 1 should be able to acquire.
	err = lock1App1.Lock(ctx)
	require.NoError(t, err)
	// lock1 is held by app 1, so app 2 should NOT be able to acquire.
	err = lock1App2.Lock(ctx)
	require.True(t, status.IsResourceExhaustedError(err), "unexpected error %T", err)
	// lock2 is not held by anyone though, so app 2 should be able to acquire.
	err = lock2App2.Lock(ctx)
	require.NoError(t, err)
	// app1 should be able to release lock1 successfully.
	err = lock1App1.Unlock(ctx)
	require.NoError(t, err)
	// app2 should now be able to acquire lock1.
	err = lock1App2.Lock(ctx)
	require.NoError(t, err)
}

func TestShardsMigration(t *testing.T) {
	ctx := t.Context()
	env := testenv.GetTestEnv(t)

	ring := testredis.StartShardedTCP(t, 2)
	// Configure a ring client with 2 configured shards but only 1 shard
	// enabled.
	allAddrs := ring.Addrs()
	defaultEnabledAddrs := allAddrs[:1]

	// Set up an in-memory provider to avoid race conditions with flagd's
	// file watching goroutines.
	provider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
		"test_redis.sharded.migration": {
			State:          memprovider.Enabled,
			DefaultVariant: "default",
			Variants: map[string]any{
				"enable-all": map[string]any{"enabled_addrs": allAddrs},
				"default":    map[string]any{},
			},
		},
	})
	err := openfeature.SetProviderAndWait(provider)
	require.NoError(t, err)

	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	// Create a ring client.
	opts := &redisutil.Opts{
		Addrs:           allAddrs,
		MigrationConfig: redisutil.NewMigrationConfig(fp, allAddrs, defaultEnabledAddrs, "test_redis.sharded.migration"),
	}
	rdb, err := redisutil.NewClientWithOpts(opts, env.GetHealthChecker(), "test_sharded_redis")
	require.NoError(t, err)
	defer rdb.Close()
	// Create individual clients too, so we can send commands directly for
	// assertion purposes.
	rdb0 := ring.Shards[0].Client()
	rdb1 := ring.Shards[1].Client()

	// Write a bunch of random keys.
	for range 100 {
		key := "test:" + rand.Text()
		err = rdb.Set(ctx, key, "1", 0).Err()
		require.NoError(t, err)
	}
	// Only the first shard should have any keys written.
	keys0, err := rdb0.Keys(ctx, "test:*").Result()
	require.NoError(t, err)
	require.Equal(t, 100, len(keys0))
	keys1, err := rdb1.Keys(ctx, "test:*").Result()
	require.NoError(t, err)
	require.Equal(t, 0, len(keys1))

	// Now update the experiment config to enable both shards.
	provider = memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
		"test_redis.sharded.migration": {
			State:          memprovider.Enabled,
			DefaultVariant: "enable-all",
			Variants: map[string]any{
				"enable-all": map[string]any{"enabled_addrs": allAddrs},
				"default":    map[string]any{},
			},
		},
	})
	err = openfeature.SetProviderAndWait(provider)
	require.NoError(t, err)

	// Write random keys again. Eventually, one of them should land on the
	// second shard now that it's enabled.
	var pollErr error
	require.Eventually(t, func() bool {
		key := "test:" + rand.Text()
		if err := rdb.Set(ctx, key, "1", 0).Err(); err != nil {
			pollErr = fmt.Errorf("write key: %w", err)
			return true
		}
		keys1, err := rdb1.Keys(ctx, "test:*").Result()
		if err != nil {
			pollErr = fmt.Errorf("read keys from the second shard: %w", err)
			return true
		}
		return len(keys1) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, pollErr)
}

func BenchmarkCommandBuffer_Flush_HIncrBy(b *testing.B) {
	addr := testredis.Start(b).Target
	rdb := redis.NewClient(redisutil.TargetToOptions(addr))
	ctx := context.Background()
	buf := redisutil.NewCommandBuffer(rdb)

	for _, p := range []struct {
		nRedisKeys int
		nHashKeys  int
	}{
		{1, 1},
		{10, 1},
		{1, 10},
		{10, 10},
		{100, 100},
	} {
		b.Run(fmt.Sprintf("Keys=%d,Fields=%d,", p.nRedisKeys, p.nHashKeys), func(b *testing.B) {
			for i := 0; i < b.N; i++ {

				for r := 0; r < p.nRedisKeys; r++ {
					for h := 0; h < p.nHashKeys; h++ {
						err := buf.HIncrBy(ctx, fmt.Sprintf("test_redis_key_%d", r), fmt.Sprintf("test_hash_key_%d", h), 1)
						require.NoError(b, err)
					}
				}
				err := buf.Flush(ctx)
				require.NoError(b, err)
			}
		})
	}
}

// fakeRedisError stands in for a reply Redis returns as an error, which the
// client represents with a type internal to it.
type fakeRedisError string

func (e fakeRedisError) Error() string { return string(e) }
func (fakeRedisError) RedisError()     {}

// fakeNetTimeout behaves like the net package's timeout error, which is
// unexported: it is a net.Error that timed out and also reports itself as
// context.DeadlineExceeded through errors.Is.
type fakeNetTimeout struct{}

func (fakeNetTimeout) Error() string     { return "i/o timeout" }
func (fakeNetTimeout) Timeout() bool     { return true }
func (fakeNetTimeout) Temporary() bool   { return true }
func (fakeNetTimeout) Is(err error) bool { return err == context.DeadlineExceeded }

func TestIsTransientError(t *testing.T) {
	// net.Dialer wraps cancellation in its own error type, whose Is method
	// matches context.Canceled without exposing it through Unwrap.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, canceledDial := (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:1")
	require.ErrorIs(t, canceledDial, context.Canceled)

	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{name: "nil", err: nil, transient: false},
		{name: "canceled context", err: context.Canceled, transient: false},
		{name: "canceled dial", err: canceledDial, transient: false},
		{name: "joined cancellation", err: errors.Join(io.EOF, context.Canceled), transient: false},
		{name: "multiply wrapped cancellation", err: fmt.Errorf("read: %w; dial: %w", io.EOF, canceledDial), transient: false},
		{name: "expired context", err: context.DeadlineExceeded, transient: false},
		{name: "wrapped expired context", err: fmt.Errorf("read stream: %w", context.DeadlineExceeded), transient: false},
		{name: "dropped connection", err: io.EOF, transient: true},
		{name: "truncated reply", err: io.ErrUnexpectedEOF, transient: true},
		{name: "connection refused", err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, transient: true},
		{name: "broken pipe", err: &net.OpError{Op: "write", Err: syscall.EPIPE}, transient: true},
		{name: "closed client", err: redis.ErrClosed, transient: false},
		{name: "ring unavailable", err: errors.New("redis: all ring shards are down"), transient: false},
		{name: "malformed reply", err: errors.New("redis: can't parse array reply"), transient: false},
		{name: "timeout", err: os.ErrDeadlineExceeded, transient: true},
		{name: "dial timeout", err: &net.OpError{Op: "dial", Err: fakeNetTimeout{}}, transient: true},
		{name: "missing key", err: redis.Nil, transient: false},
		{name: "loading", err: fakeRedisError("LOADING Redis is loading the dataset in memory"), transient: true},
		{name: "read only replica", err: fakeRedisError("READONLY You can't write against a read only replica."), transient: true},
		{name: "too many clients", err: fakeRedisError("ERR max number of clients reached"), transient: true},
		{name: "wrapped loading", err: fmt.Errorf("check stream: %w", fakeRedisError("LOADING Redis is loading the dataset in memory")), transient: true},
		{name: "wrong type", err: fakeRedisError("WRONGTYPE Operation against a key holding the wrong kind of value"), transient: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transient := redisutil.IsTransientError(tc.err)
			require.Equal(t, tc.transient, transient)
		})
	}
}
