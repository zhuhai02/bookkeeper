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

package com.tongtech.bookkeeper.stream.cli.commands.namespace;

import static com.google.common.base.Preconditions.checkArgument;
import static com.tongtech.bookkeeper.common.concurrent.FutureUtils.result;
import static com.tongtech.bookkeeper.stream.cli.Commands.OP_GET;

import com.tongtech.bookkeeper.clients.admin.StorageAdminClient;
import com.tongtech.bookkeeper.clients.exceptions.NamespaceNotFoundException;
import com.tongtech.bookkeeper.stream.cli.commands.AdminCommand;
import com.tongtech.bookkeeper.stream.cli.commands.namespace.GetNamespaceCommand.Flags;
import com.tongtech.bookkeeper.stream.proto.NamespaceProperties;
import com.tongtech.bookkeeper.tools.common.BKFlags;
import com.tongtech.bookkeeper.tools.framework.CliFlags;
import com.tongtech.bookkeeper.tools.framework.CliSpec;

/**
 * Command to get a namespace.
 */
public class GetNamespaceCommand extends AdminCommand<Flags> {

    private static final String NAME = OP_GET;
    private static final String DESC = "Get the details of a namespace";

    /**
     * Flags for the get namespace command.
     */
    public static class Flags extends CliFlags {
    }

    public GetNamespaceCommand() {
        super(CliSpec.<Flags>newBuilder()
            .withName(NAME)
            .withDescription(DESC)
            .withFlags(new Flags())
            .withArgumentsUsage("<namespace-name>")
            .build());
    }

    @Override
    protected void run(StorageAdminClient admin,
                       BKFlags globalFlags,
                       Flags cmdFlags) throws Exception {
        checkArgument(!cmdFlags.arguments.isEmpty(),
            "Namespace name is not provided");

        String namespaceName = cmdFlags.arguments.get(0);
        try {
            NamespaceProperties ns = result(
                admin.getNamespace(namespaceName));
            spec.console().println("Namespace '" + namespaceName + "' :");
            spec.console().println(ns);
        } catch (NamespaceNotFoundException nfe) {
            spec.console().println("Namespace '" + namespaceName + "' does not exist");
        }
    }

}
