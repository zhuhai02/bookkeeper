/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.tongtech.bookkeeper.tools.cli.commands;

import static com.tongtech.bookkeeper.tools.common.BKCommandCategories.CATEGORY_INFRA_SERVICE;

import com.tongtech.bookkeeper.tools.cli.commands.autorecovery.ListUnderReplicatedCommand;
import com.tongtech.bookkeeper.tools.cli.commands.autorecovery.LostBookieRecoveryDelayCommand;
import com.tongtech.bookkeeper.tools.cli.commands.autorecovery.ToggleCommand;
import com.tongtech.bookkeeper.tools.cli.commands.autorecovery.TriggerAuditCommand;
import com.tongtech.bookkeeper.tools.cli.commands.autorecovery.WhoIsAuditorCommand;
import com.tongtech.bookkeeper.tools.common.BKFlags;
import com.tongtech.bookkeeper.tools.framework.CliCommandGroup;
import com.tongtech.bookkeeper.tools.framework.CliSpec;

/**
 * Commands on some specific operation.
 */
public class AutoRecoveryCommandGroup extends CliCommandGroup<BKFlags> {

    private static final String NAME = "autorecovery";
    private static final String DESC = "Command on some specific operation.";

    private static final CliSpec<BKFlags> spec = CliSpec.<BKFlags>newBuilder()
        .withName(NAME)
        .withDescription(DESC)
        .withCategory(CATEGORY_INFRA_SERVICE)
        .addCommand(new WhoIsAuditorCommand())
        .addCommand(new TriggerAuditCommand())
        .addCommand(new ToggleCommand())
        .addCommand(new TriggerAuditCommand())
        .addCommand(new ListUnderReplicatedCommand())
        .addCommand(new LostBookieRecoveryDelayCommand())
        .build();

    public AutoRecoveryCommandGroup() {
        super(spec);
    }
}
