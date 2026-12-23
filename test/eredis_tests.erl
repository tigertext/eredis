-module(eredis_tests).

-include_lib("eunit/include/eunit.hrl").
-include("eredis.hrl").

-import(eredis, [create_multibulk/1]).

connect_test() ->
    ?assertMatch({ok, _}, eredis:start_link("127.0.0.1", 6379)),
    ?assertMatch({ok, _}, eredis:start_link("localhost", 6379)).

connect_socket_options_test() ->
    ?assertMatch({ok, _}, eredis:start_link([{socket_options, [{keepalive, true}]}])),
    ?assertMatch({ok, _}, eredis:start_link("localhost", 6379, 0, "",100, 5000, [{keepalive, true}])).

get_set_test() ->
    C = c(),
    ?assertMatch({ok, _}, eredis:q(C, ["DEL", foo])),

    ?assertEqual({ok, undefined}, eredis:q(C, ["GET", foo])),
    ?assertEqual({ok, <<"OK">>}, eredis:q(C, ["SET", foo, bar])),
    ?assertEqual({ok, <<"bar">>}, eredis:q(C, ["GET", foo])).


delete_test() ->
    C = c(),
    ?assertMatch({ok, _}, eredis:q(C, ["DEL", foo])),

    ?assertEqual({ok, <<"OK">>}, eredis:q(C, ["SET", foo, bar])),
    ?assertEqual({ok, <<"1">>}, eredis:q(C, ["DEL", foo])),
    ?assertEqual({ok, undefined}, eredis:q(C, ["GET", foo])).

mset_mget_test() ->
    C = c(),
    Keys = lists:seq(1, 1000),

    ?assertMatch({ok, _}, eredis:q(C, ["DEL" | Keys])),

    KeyValuePairs = [[K, K*2] || K <- Keys],
    ExpectedResult = [list_to_binary(integer_to_list(K * 2)) || K <- Keys],

    ?assertEqual({ok, <<"OK">>}, eredis:q(C, ["MSET" | lists:flatten(KeyValuePairs)])),
    ?assertEqual({ok, ExpectedResult}, eredis:q(C, ["MGET" | Keys])),
    ?assertMatch({ok, _}, eredis:q(C, ["DEL" | Keys])).

exec_test() ->
    C = c(),

    ?assertMatch({ok, _}, eredis:q(C, ["LPUSH", "k1", "b"])),
    ?assertMatch({ok, _}, eredis:q(C, ["LPUSH", "k1", "a"])),
    ?assertMatch({ok, _}, eredis:q(C, ["LPUSH", "k2", "c"])),

    ?assertEqual({ok, <<"OK">>}, eredis:q(C, ["MULTI"])),
    ?assertEqual({ok, <<"QUEUED">>}, eredis:q(C, ["LRANGE", "k1", "0", "-1"])),
    ?assertEqual({ok, <<"QUEUED">>}, eredis:q(C, ["LRANGE", "k2", "0", "-1"])),

    ExpectedResult = [[<<"a">>, <<"b">>], [<<"c">>]],

    ?assertEqual({ok, ExpectedResult}, eredis:q(C, ["EXEC"])),

    ?assertMatch({ok, _}, eredis:q(C, ["DEL", "k1", "k2"])).

exec_nil_test() ->
    C1 = c(),
    C2 = c(),

    ?assertEqual({ok, <<"OK">>}, eredis:q(C1, ["WATCH", "x"])),
    ?assertMatch({ok, _}, eredis:q(C2, ["INCR", "x"])),
    ?assertEqual({ok, <<"OK">>}, eredis:q(C1, ["MULTI"])),
    ?assertEqual({ok, <<"QUEUED">>}, eredis:q(C1, ["GET", "x"])),
    ?assertEqual({ok, undefined}, eredis:q(C1, ["EXEC"])),
    ?assertMatch({ok, _}, eredis:q(C1, ["DEL", "x"])).

pipeline_test() ->
    C = c(),

    P1 = [["SET", a, "1"],
          ["LPUSH", b, "3"],
          ["LPUSH", b, "2"]],

    ?assertEqual([{ok, <<"OK">>}, {ok, <<"1">>}, {ok, <<"2">>}],
                 eredis:qp(C, P1)),

    P2 = [["MULTI"],
          ["GET", a],
          ["LRANGE", b, "0", "-1"],
          ["EXEC"]],

    ?assertEqual([{ok, <<"OK">>},
                  {ok, <<"QUEUED">>},
                  {ok, <<"QUEUED">>},
                  {ok, [<<"1">>, [<<"2">>, <<"3">>]]}],
                 eredis:qp(C, P2)),

    ?assertMatch({ok, _}, eredis:q(C, ["DEL", a, b])).

pipeline_mixed_test() ->
    C = c(),
    P1 = [["LPUSH", c, "1"] || _ <- lists:seq(1, 100)],
    P2 = [["LPUSH", d, "1"] || _ <- lists:seq(1, 100)],
    Expect = [{ok, list_to_binary(integer_to_list(I))} || I <- lists:seq(1, 100)],
    spawn(fun () ->
                  erlang:yield(),
                  ?assertEqual(Expect, eredis:qp(C, P1))
          end),
    spawn(fun () ->
                  ?assertEqual(Expect, eredis:qp(C, P2))
          end),
    timer:sleep(10),
    ?assertMatch({ok, _}, eredis:q(C, ["DEL", c, d])).

q_noreply_test() ->
    C = c(),
    ?assertEqual(ok, eredis:q_noreply(C, ["GET", foo])),
    ?assertEqual(ok, eredis:q_noreply(C, ["SET", foo, bar])),
    %% Even though q_noreply doesn't wait, it is sent before subsequent requests:
    ?assertEqual({ok, <<"bar">>}, eredis:q(C, ["GET", foo])).

q_async_test() ->
    C = c(),
    ?assertEqual({ok, <<"OK">>}, eredis:q(C, ["SET", foo, bar])),
    ?assertEqual(ok, eredis:q_async(C, ["GET", foo], self())),
    receive
        {response, Msg} ->
            ?assertEqual(Msg, {ok, <<"bar">>}),
            ?assertMatch({ok, _}, eredis:q(C, ["DEL", foo]))
    end.

c() ->
    Res = eredis:start_link(),
    ?assertMatch({ok, _}, Res),
    {ok, C} = Res,
    C.



c_no_reconnect() ->
    Res = eredis:start_link("127.0.0.1", 6379, 0, "", no_reconnect),
    ?assertMatch({ok, _}, Res),
    {ok, C} = Res,
    C.

multibulk_test_() ->
    [?_assertEqual(<<"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n">>,
                   list_to_binary(create_multibulk(["SET", "foo", "bar"]))),
     ?_assertEqual(<<"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n">>,
                   list_to_binary(create_multibulk(['SET', foo, bar]))),

     ?_assertEqual(<<"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\n123\r\n">>,
                   list_to_binary(create_multibulk(['SET', foo, 123]))),

     ?_assertThrow({cannot_store_floats, 123.5},
                   list_to_binary(create_multibulk(['SET', foo, 123.5])))
    ].

undefined_database_test() ->
    ?assertMatch({ok,_}, eredis:start_link("localhost", 6379, undefined)).

connection_failure_during_start_no_reconnect_test() ->
    process_flag(trap_exit, true),
    Res = eredis:start_link("localhost", 6378, 0, "", no_reconnect),
    ?assertMatch({error, _}, Res),
    IsDead = receive {'EXIT', _, _} -> died
             after 1000 -> still_alive end,
    process_flag(trap_exit, false),
    ?assertEqual(died, IsDead).

connection_failure_during_start_reconnect_test() ->
    process_flag(trap_exit, true),
    %% start_link/5 connects synchronously in this fork (49c714f), so ask for
    %% the async start this test covers.
    Res = eredis:start_link("localhost", 6378, 0, "", 100, 5000, false, [], false),
    ?assertMatch({ok, _}, Res),
    {ok, ClientPid} = Res,
    IsDead = receive {'EXIT', ClientPid, _} -> died
             after 400 -> still_alive end,
    process_flag(trap_exit, false),
    ?assertEqual(still_alive, IsDead).

%% READONLY (CP-1003, CP-1093). Standalone Redis rejects READONLY ("cluster
%% support disabled"), so a successful connect proves it was not sent.
readonly_default_off_test() ->
    {ok, C1} = eredis:start_link([]),
    ?assertEqual({ok, <<"PONG">>}, eredis:q(C1, ["PING"])),
    {ok, C2} = eredis:start_link([{readonly, false}]),
    ?assertEqual({ok, <<"PONG">>}, eredis:q(C2, ["PING"])),
    {ok, C3} = eredis_client:start_link("127.0.0.1", 6379, 0, "", 100, 5000,
                                        true, [], false),
    ?assertEqual({ok, <<"PONG">>}, eredis:q(C3, ["PING"])),
    [eredis:stop(C) || C <- [C1, C2, C3]].

readonly_rejected_test() ->
    process_flag(trap_exit, true),
    Res = eredis:start_link([{readonly, true}]),
    receive {'EXIT', _, _} -> ok after 1000 -> ok end,
    process_flag(trap_exit, false),
    ?assertMatch({error, {_State, {readonly_error, {unexpected_data, {ok, <<"-ERR", _/binary>>}}}}}, Res).

%% A fake server that answers +OK to every inline command and reports each
%% one, so the test can see the handshake of the first connection and of the
%% reconnect after the server closes it.
readonly_sent_after_select_and_on_reconnect_test() ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {packet, line}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Self = self(),
    Server = spawn_link(fun() -> readonly_fake_server(L, Self, 1) end),
    {ok, C} = eredis:start_link([{port, Port}, {database, 1}, {readonly, true}]),
    ?assertEqual([<<"SELECT 1\r\n">>, <<"READONLY\r\n">>], readonly_handshake(1)),
    Server ! close,
    ?assertEqual([<<"SELECT 1\r\n">>, <<"READONLY\r\n">>], readonly_handshake(2)),
    unlink(Server),
    exit(Server, kill),
    stop_with_reconnect_loop(C),
    gen_tcp:close(L).

%% A handshake failure on (re)connect must close the socket it opened:
%% reconnect_loop/2 retries in the same process, so an open socket per
%% failed attempt would leak until the client stops.
readonly_rejected_closes_socket_test() ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {packet, line}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Self = self(),
    Server = spawn_link(fun() -> [readonly_reject_once(L, Self, N) || N <- [1, 2]] end),
    {ok, C} = eredis_client:start_link("127.0.0.1", Port, undefined, "", 100, 5000,
                                       false, [], false, true),
    [?assertEqual({N, {error, closed}},
                  receive {after_reject, N, R} -> {N, R} after 5000 -> {N, timeout} end)
     || N <- [1, 2]],
    unlink(Server),
    exit(Server, kill),
    stop_with_reconnect_loop(C),
    gen_tcp:close(L).

readonly_reject_once(L, Parent, N) ->
    {ok, S} = gen_tcp:accept(L),
    {ok, <<"READONLY\r\n">>} = gen_tcp:recv(S, 0, 2000),
    ok = gen_tcp:send(S, <<"-ERR denied\r\n">>),
    Parent ! {after_reject, N, gen_tcp:recv(S, 0, 1000)},
    gen_tcp:close(S).

%% eredis:stop/1 exits the client with reason normal, which does not stop a
%% linked reconnect_loop/2; shutdown does, so it cannot outlive the test.
stop_with_reconnect_loop(C) ->
    unlink(C),
    Ref = erlang:monitor(process, C),
    exit(C, shutdown),
    receive {'DOWN', Ref, process, C, _} -> ok after 2000 -> error(client_alive) end.

readonly_handshake(Conn) ->
    [receive {cmd, Conn, Line} -> Line after 2000 -> timeout end || _ <- [1, 2]].

readonly_fake_server(L, Parent, Conn) ->
    {ok, S} = gen_tcp:accept(L),
    readonly_fake_loop(L, S, Parent, Conn).

readonly_fake_loop(L, S, Parent, Conn) ->
    ok = inet:setopts(S, [{active, once}]),
    receive
        {tcp, S, Line} ->
            Parent ! {cmd, Conn, Line},
            ok = gen_tcp:send(S, <<"+OK\r\n">>),
            readonly_fake_loop(L, S, Parent, Conn);
        close ->
            gen_tcp:close(S),
            readonly_fake_server(L, Parent, Conn + 1)
    end.

tcp_closed_test() ->
    C = c(),
    tcp_closed_rig(C).

tcp_closed_no_reconnect_test() ->
    C = c_no_reconnect(),
    tcp_closed_rig(C).

tcp_closed_rig(C) ->
    %% Queue two requests on the client, then trick it into thinking the
    %% connection to redis has been closed. This behavior can be observed
    %% when Redis closes an idle connection just as a traffic burst starts.
    %% The client is suspended until both requests sit in its mailbox, so
    %% the fake close always lands after them and before any Redis reply
    %% (nothing reaches the socket until the client resumes).
    ok = sys:suspend(C),
    Pids = [ remote_query(fun(Cmd) -> eredis:q(C, Cmd) end, M)
             || M <- [{1, ["GET", "foo"]}, {2, ["GET", "bar"]}] ],
    ok = wait_for_queue_len(C, 2, 100),
    C ! {tcp_closed, fake_socket},
    ok = sys:resume(C),
    Results = gather_remote_queries(Pids),
    ?assertEqual({error, tcp_closed}, proplists:get_value(1, Results)),
    ?assertEqual({error, tcp_closed}, proplists:get_value(2, Results)).

wait_for_queue_len(_Pid, _Len, 0) ->
    {error, queue_len_timeout};
wait_for_queue_len(Pid, Len, Tries) ->
    case process_info(Pid, message_queue_len) of
        {message_queue_len, N} when N >= Len -> ok;
        _ -> timer:sleep(10), wait_for_queue_len(Pid, Len, Tries - 1)
    end.

remote_query(Fun, {Id, Cmd}) ->
    Parent = self(),
    spawn(fun() ->
                  Result = Fun(Cmd),
                  Parent ! {self(), Id, Result}
          end).

gather_remote_queries(Pids) ->
    gather_remote_queries(Pids, []).

gather_remote_queries([], Acc) ->
    Acc;
gather_remote_queries([Pid | Rest], Acc) ->
    receive
        {Pid, Id, Result} ->
            gather_remote_queries(Rest, [{Id, Result} | Acc])
    after
        10000 ->
            error({gather_remote_queries, timeout})
    end.
