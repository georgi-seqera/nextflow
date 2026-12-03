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

import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.channels.ServerSocketChannel
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import groovy.json.JsonSlurper
import nextflow.SysEnv
import spock.lang.Specification
/**
 * Tests for {@link WorkloadIdentityFusionEnv} against a fake head-job workload agent socket.
 */
class WorkloadIdentityFusionEnvTest extends Specification {

    Path dir
    Path sock
    ServerSocketChannel server
    Thread loop
    final requests = new ConcurrentLinkedQueue<Map>()

    def setup() {
        // unix socket paths are limited to ~104 bytes on macOS, so keep them short
        dir = Files.createTempDirectory(Path.of('/tmp'), 'wif')
        sock = dir.resolve('a.sock')
        Files.writeString(Path.of("${sock}.secret"), 's3cret\n')
    }

    def cleanup() {
        SysEnv.pop()
        server?.close()
        loop?.join(2000)
        dir?.toFile()?.deleteDir()
    }

    /** A fake head-job agent: one newline-terminated JSON request, one reply per connection. */
    private void startServer(Closure<String> reply) {
        server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)
        server.bind(UnixDomainSocketAddress.of(sock))
        loop = Thread.start {
            while( server.isOpen() ) {
                def ch
                try { ch = server.accept() } catch( IOException ignored ) { return }
                Thread.start {
                    ch.withCloseable {
                        final reader = new BufferedReader(new InputStreamReader(Channels.newInputStream(ch), StandardCharsets.UTF_8))
                        final req = new JsonSlurper().parseText(reader.readLine()) as Map
                        requests << req
                        ch.write(ByteBuffer.wrap((reply.call(req) + '\n').getBytes(StandardCharsets.UTF_8)))
                    }
                }
            }
        }
    }

    private void agentEnv(Map extra = [:]) {
        SysEnv.push([TOWER_WORKLOAD_AGENT_SOCKET: sock.toString(), TOWER_WORKLOAD_CONFIG_BASE64: 'x'] + extra)
    }

    def 'should return empty for a non-s3 scheme or without the socket env'() {
        given:
        SysEnv.push(ENV)

        expect:
        new WorkloadIdentityFusionEnv().getEnvironment(SCHEME, null) == [:]

        where:
        SCHEME  | ENV
        'gs'    | [TOWER_WORKLOAD_AGENT_SOCKET: '/nope', TOWER_WORKLOAD_CONFIG_BASE64: 'x']
        'az'    | [TOWER_WORKLOAD_AGENT_SOCKET: '/nope', TOWER_WORKLOAD_CONFIG_BASE64: 'x']
        's3'    | [:]
        's3'    | [TOWER_WORKLOAD_AGENT_SOCKET: '']
    }

    def 'should request a child token and return the task env'() {
        given:
        int n = 0
        startServer { Map req -> req.secret == 's3cret' ? "{\"token\":\"child-${++n}\"}" : '{"error":"bad secret"}' }
        agentEnv(TOWER_WORKLOAD_CONFIG_BASE64: 'Y2Zn', AWS_REGION: 'eu-west-1')

        when:
        def result = new WorkloadIdentityFusionEnv().getEnvironment('s3', null)

        then:
        requests.size() == 1
        requests.peek() == [op: 'child_identity', secret: 's3cret']
        result == [
            TOWER_WORKLOAD_IDENTITY_TOKEN: 'child-1',
            TOWER_WORKLOAD_CONFIG_BASE64 : 'Y2Zn',
            AWS_CONFIG_FILE              : '/run/seqera-wif/aws-config',
            AWS_PROFILE                  : 'aws',
            AWS_REGION                   : 'eu-west-1',
        ]
    }

    def 'should be safe to call from parallel submit threads'() {
        given:
        def counter = new AtomicInteger()
        startServer { Map req -> "{\"token\":\"t${counter.incrementAndGet()}\"}" }
        agentEnv()
        def env = new WorkloadIdentityFusionEnv()
        def pool = Executors.newFixedThreadPool(8)

        when:
        def futures = (1..40).collect { pool.submit({ env.getEnvironment('s3', null).TOWER_WORKLOAD_IDENTITY_TOKEN } as Callable) }
        def tokens = futures.collect { it.get(10, TimeUnit.SECONDS) } as Set

        then:
        tokens.size() == 40
        requests.size() == 40

        cleanup:
        pool.shutdownNow()
    }

    def 'should fail when the agent returns an error'() {
        given:
        startServer { Map req -> '{"error":"parent chain revoked"}' }
        agentEnv()

        when:
        new WorkloadIdentityFusionEnv().getEnvironment('s3', null)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('parent chain revoked')
    }

    def 'should not echo a malformed reply in the error'() {
        given:
        startServer { Map req -> 'not-json eyJsecret' }
        agentEnv()

        when:
        new WorkloadIdentityFusionEnv().getEnvironment('s3', null)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('malformed reply')
        !e.message.contains('eyJsecret')
        e.cause == null
    }

    def 'should fail when the socket is not there'() {
        given:
        agentEnv()

        when:
        new WorkloadIdentityFusionEnv().getEnvironment('s3', null)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('child_identity request')
    }

    def 'should fail when the socket is set but the workload config is not'() {
        given:
        SysEnv.push([TOWER_WORKLOAD_AGENT_SOCKET: sock.toString()])

        when:
        new WorkloadIdentityFusionEnv().getEnvironment('s3', null)

        then:
        def e = thrown(IllegalStateException)
        e.message.contains('TOWER_WORKLOAD_CONFIG_BASE64')
    }

}
