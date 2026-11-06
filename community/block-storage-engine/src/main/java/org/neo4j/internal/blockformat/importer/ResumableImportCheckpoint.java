/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.internal.blockformat.importer;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.ResumableState;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;

class ResumableImportCheckpoint {
    enum Step {
        NODE_ID_MAPPING,
        RELATIONSHIP_IR_WRITING,
        STORE_WRITING;

        /**
         * @param lastCompletedStep the last step a checkpoint recorded, or {@code null} if none did.
         * @return whether this step is covered by {@code lastCompletedStep}.
         */
        boolean isCompletedBy(Step lastCompletedStep) {
            if (lastCompletedStep == null) {
                return false;
            }
            return this.ordinal() <= lastCompletedStep.ordinal();
        }
    }

    /**
     * Writes a checkpoint to {@code resumableStateAccessor} that records the current {@code step} and the given states.
     *
     * @param states should include all states relevant to the given step and previous steps.
     */
    static void checkpoint(Step step, ResumableStateAccessor resumableStateAccessor, ResumableState... states)
            throws IOException {
        ResumableStateDataBuilder resumableStateDataBuilder = new ResumableStateDataBuilder();
        resumableStateDataBuilder.setStepOrdinal((byte) step.ordinal());
        for (ResumableState resumableState : states) {
            resumableState.checkpoint(resumableStateDataBuilder);
        }
        resumableStateAccessor.writeCheckpoint(resumableStateDataBuilder.build());
    }

    /**
     * Get a {@link Resumer} that can read and resume from the last checkpoint.
     */
    static Resumer resumer(ResumableStateAccessor resumableStateAccessor) throws IOException {
        return new Resumer(resumableStateAccessor);
    }

    static class Resumer {
        private final ResumableStateData resumableStateData;

        private Resumer(ResumableStateAccessor resumableStateAccessor) throws IOException {
            try (DataInputStream checkpointStream = resumableStateAccessor.lastCheckpoint()) {
                if (checkpointStream == null) {
                    resumableStateData = null;
                } else {
                    try {
                        resumableStateData = ResumableStateData.fromInputStream(checkpointStream);
                    } catch (EOFException e) {
                        throw new IOException("Checkpoint is incomplete.", e);
                    }
                }
            }
        }

        /**
         * @return the last step that completed successfully in the last checkpoint
         */
        Step getLastCompletedStep() throws IOException {
            if (resumableStateData == null) {
                return null;
            }
            if (resumableStateData.stepOrdinal() < 0 || resumableStateData.stepOrdinal() >= Step.values().length) {
                throw new IOException("Checkpoint refers to unknown import step " + resumableStateData.stepOrdinal());
            }
            return Step.values()[resumableStateData.stepOrdinal()];
        }

        /**
         * Resume the given states from the last checkpoint.
         */
        void resume(ResumableState... states) throws IOException {
            if (resumableStateData == null) {
                for (ResumableState resumableState : states) {
                    resumableState.resumeFromStart();
                }
            } else {
                for (ResumableState resumableState : states) {
                    resumableState.resumeFromCheckpoint(resumableStateData);
                }
            }
        }
    }
}
