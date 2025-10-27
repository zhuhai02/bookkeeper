/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.tongtech.bookkeeper.stream.cli;

import static com.tongtech.bookkeeper.tools.common.BKCommandCategories.CATEGORY_TABLE_SERVICE;

import com.tongtech.bookkeeper.stream.cli.commands.table.DelCommand;
import com.tongtech.bookkeeper.stream.cli.commands.table.GetCommand;
import com.tongtech.bookkeeper.stream.cli.commands.table.IncrementCommand;
import com.tongtech.bookkeeper.stream.cli.commands.table.PutCommand;
import com.tongtech.bookkeeper.tools.common.BKFlags;
import com.tongtech.bookkeeper.tools.framework.CliCommandGroup;
import com.tongtech.bookkeeper.tools.framework.CliSpec;

/**
 * Commands that interact with tables.
 */
public class TableCommandGroup extends CliCommandGroup<BKFlags> {

    private static final String NAME = "table";
    private static final String DESC = "Commands on interacting with tables";

    private static final CliSpec<BKFlags> spec = CliSpec.<BKFlags>newBuilder()
        .withName(NAME)
        .withDescription(DESC)
        .withParent("bkctl")
        .withCategory(CATEGORY_TABLE_SERVICE)
        .addCommand(new PutCommand())
        .addCommand(new GetCommand())
        .addCommand(new IncrementCommand())
        .addCommand(new DelCommand())
        .build();

    public TableCommandGroup() {
        super(spec);
    }
}
