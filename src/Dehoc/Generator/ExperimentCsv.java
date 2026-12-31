package Dehoc.Generator;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

final class ExperimentCsv {
    final Table runs;
    final Table backlog;
    final Table details;
    final Table timings;

    ExperimentCsv(Table runs, Table backlog, Table details, Table timings) {
        this.runs = runs;
        this.backlog = backlog;
        this.details = details;
        this.timings = timings;
    }

    static final class Table implements AutoCloseable {
        private final BufferedWriter writer;

        Table(Path directory, String name, String header) throws IOException {
            writer = Files.newBufferedWriter(directory.resolve(name), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            try {
                writer.write(header);
                writer.newLine();
            } catch (IOException failure) {
                try {
                    writer.close();
                } catch (IOException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw failure;
            }
        }

        void row(Object... fields) throws IOException {
            for (int i = 0; i < fields.length; i++) {
                if (i != 0) {
                    writer.write(',');
                }
                if (fields[i] == null) {
                    continue;
                }
                String field = fields[i].toString();
                if (field.indexOf(',') >= 0 || field.indexOf('"') >= 0
                        || field.indexOf('\n') >= 0 || field.indexOf('\r') >= 0) {
                    writer.write('"');
                    writer.write(field.replace("\"", "\"\""));
                    writer.write('"');
                } else {
                    writer.write(field);
                }
            }
            writer.newLine();
        }

        @Override
        public void close() throws IOException {
            writer.close();
        }

        void flush() throws IOException {
            writer.flush();
        }
    }
}
