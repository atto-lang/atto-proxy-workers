-module(atto_frame).
-export([encode/1, decode/1]).
-define(MAX, 1048576).
encode(B) when is_binary(B), byte_size(B)>0, byte_size(B)=< ?MAX -> {ok, <<(byte_size(B)):32/big,B/binary>>};
encode(_) -> {error,invalid_length}.
decode(<<N:32/big,_/binary>>) when N=:=0; N> ?MAX -> {error,invalid_length};
decode(<<N:32/big,B:N/binary,Rest/binary>>) -> {ok,B,Rest};
decode(B) when is_binary(B) -> more.
