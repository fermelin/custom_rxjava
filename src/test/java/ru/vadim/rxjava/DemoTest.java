package ru.vadim.rxjava;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class DemoTest {

    @Test
    void demoRunsToCompletion() {
        assertDoesNotThrow(() -> Demo.main(new String[0]));
    }
}
