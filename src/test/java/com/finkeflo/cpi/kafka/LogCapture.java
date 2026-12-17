/*-
 * #%L
 * Kafka Adapter Plus
 * %%
 * Copyright (C) 2026 Florian Kube
 * %%
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 * #L%
 */
package com.finkeflo.cpi.kafka;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Captures the slf4j-simple lines a test logs to {@code System.err}. */
final class LogCapture {

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private LogCapture() {
    }

    /**
     * The lines this thread logs while {@code action} runs. Clients left by earlier tests keep
     * logging from their own threads meanwhile.
     */
    static String thisThread(ThrowingRunnable action) throws Exception {
        PrintStream original = System.err;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, "UTF-8"));
        try {
            action.run();
        } finally {
            System.setErr(original);
        }
        String thisThread = "[" + Thread.currentThread().getName() + "] ";
        StringBuilder lines = new StringBuilder();
        for (String line : new String(captured.toByteArray(), StandardCharsets.UTF_8).split("\\R")) {
            if (line.startsWith(thisThread)) {
                lines.append(line).append('\n');
            }
        }
        return lines.toString();
    }

    /**
     * Keeps the lines that contain {@code marker}, from every thread, while still writing everything
     * to the original {@code System.err}. For integration tests whose adapter logs on the Camel
     * scheduler threads; tests pick their own lines by a unique value such as the group id.
     * {@link #close()} restores the original stream.
     */
    static Tee tee(String marker) throws Exception {
        return new Tee(marker);
    }

    static final class Tee implements AutoCloseable {
        private final PrintStream original = System.err;
        private final String marker;
        private final List<String> lines = new ArrayList<>();
        private final ByteArrayOutputStream pending = new ByteArrayOutputStream();

        private Tee(String marker) throws Exception {
            this.marker = marker;
            OutputStream splitter = new OutputStream() {
                @Override
                public void write(int b) {
                    synchronized (Tee.this) {
                        original.write(b);
                        split(b);
                    }
                }

                @Override
                public void write(byte[] b, int off, int len) {
                    synchronized (Tee.this) {
                        original.write(b, off, len);
                        for (int i = off; i < off + len; i++) {
                            split(b[i]);
                        }
                    }
                }

                @Override
                public void flush() {
                    original.flush();
                }
            };
            System.setErr(new PrintStream(splitter, true, "UTF-8"));
        }

        private void split(int b) {
            if (b == '\n') {
                String line = new String(pending.toByteArray(), StandardCharsets.UTF_8).replace("\r", "");
                pending.reset();
                if (line.contains(marker)) {
                    lines.add(line);
                }
            } else {
                pending.write(b);
            }
        }

        /** The kept lines that contain {@code text}, in the order they were logged. */
        synchronized List<String> linesWith(String text) {
            return lines.stream().filter(line -> line.contains(text)).collect(Collectors.toList());
        }

        @Override
        public void close() {
            System.setErr(original);
        }
    }
}
