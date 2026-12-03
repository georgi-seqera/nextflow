/*
 * Copyright 2013-2026, Seqera Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.seqera.tower.plugin.workload

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.SysEnv
import nextflow.fusion.FusionConfig
import nextflow.fusion.FusionEnv
import org.pf4j.Extension
/**
 * Gives every Fusion task submitted against S3 its own child workload identity token.
 *
 * Prototype for PLAT-7797 (workload identity federation for Nextflow runs). It replaces the
 * standalone {@code nf-wif-proto} plugin used for the feasibility run.
 *
 * How it fits together:
 * <ul>
 *   <li>The Platform launcher starts the workload agent in the head job and exports
 *   {@code TOWER_WORKLOAD_AGENT_SOCKET}, the path of the agent's unix socket. The secret that
 *   authorises callers is in {@code <socket>.secret}. The launcher also exports
 *   {@code TOWER_WORKLOAD_CONFIG_BASE64}.</li>
 *   <li>Nextflow calls this extension once per task at submit ({@code FusionScriptLauncher} caches
 *   the result per task). It asks the head agent for a child identity token
 *   ({@code child_identity} op, see {@link WorkloadAgentClient}).</li>
 *   <li>The token and config go into the task container env. In the task, the agent started by
 *   Fusion Ignite exchanges the token for its own federation chain and writes the AWS config to
 *   {@link #TASK_AWS_CONFIG_FILE}, which Fusion and the task read through {@code AWS_PROFILE}.</li>
 * </ul>
 *
 * It is a no-op unless the scheme is {@code s3} and {@code TOWER_WORKLOAD_AGENT_SOCKET} is set.
 * It requires {@code fusion.exportStorageCredentials = false} (the default), otherwise the head job
 * credentials are exported to every task, and no job arrays, which share one child token.
 *
 * Any failure is thrown, so the task submit fails loudly instead of running without credentials.
 * Stateless, so it is safe for the parallel submit threads.
 */
@Slf4j
@Extension
@CompileStatic
class WorkloadIdentityFusionEnv implements FusionEnv {

    static final String SOCKET_ENV = 'TOWER_WORKLOAD_AGENT_SOCKET'

    static final String CONFIG_ENV = 'TOWER_WORKLOAD_CONFIG_BASE64'

    static final String TOKEN_ENV = 'TOWER_WORKLOAD_IDENTITY_TOKEN'

    // Fixed paths inside the task container: the task agent writes them, Ignite passes them on
    static final String TASK_AWS_CONFIG_FILE = '/run/seqera-wif/aws-config'

    static final String TASK_AWS_PROFILE = 'aws'

    @Override
    Map<String,String> getEnvironment(String scheme, FusionConfig config) {
        final env = SysEnv.get()
        final socket = env.get(SOCKET_ENV)
        if( scheme != 's3' || !socket )
            return Collections.<String,String>emptyMap()

        final configB64 = env.get(CONFIG_ENV)
        if( !configB64 )
            throw new IllegalStateException("Workload identity: ${SOCKET_ENV} is set but ${CONFIG_ENV} is not")

        final token = new WorkloadAgentClient(socket).childIdentity()

        final result = new HashMap<String,String>()
        result.put(TOKEN_ENV, token)
        result.put(CONFIG_ENV, configB64)
        result.put('AWS_CONFIG_FILE', TASK_AWS_CONFIG_FILE)
        result.put('AWS_PROFILE', TASK_AWS_PROFILE)
        final region = env.get('AWS_REGION')
        if( region )
            result.put('AWS_REGION', region)
        log.debug "Workload identity: got a child identity token for a task (length=${token.length()})"
        return result
    }

}
