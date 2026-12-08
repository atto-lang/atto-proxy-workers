-module(atto_frame_tests).
-include_lib("eunit/include/eunit.hrl").
roundtrip_test()-> {ok,F}=atto_frame:encode(<<"{}">>),?assertEqual({ok,<<"{}">>,<<>>},atto_frame:decode(F)).
invalid_test()->?assertEqual({error,invalid_length},atto_frame:decode(<<0:32>>)),?assertEqual(more,atto_frame:decode(<<2:32,1>>)).
