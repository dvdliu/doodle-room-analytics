package com.ministream.stream.runtime;

/** An element in a subtask's input queue, tagged with the channel it came in on. */
record Delivery(int channel, StreamElement element) {
}
