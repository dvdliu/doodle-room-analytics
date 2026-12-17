package com.ministream.stream;

/** Names a side output, a second stream an operator can send records to, like late window data. */
public record OutputTag<T>(String id) {
}
