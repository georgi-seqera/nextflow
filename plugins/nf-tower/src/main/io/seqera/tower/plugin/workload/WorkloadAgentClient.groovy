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
import java.nio.channels.SocketChannel
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
/**
 * Client for the child token socket of the head-job workload agent.
 *
 * Protocol: one request per connection. It sends {@code {"op":"child_identity","secret":"…"}\n} and
 * reads one line back, either {@code {"token":"…"}} or {@code {"error":"…"}}. The secret is in
 * {@code <socket>.secret}.
 *
 * Stateless: every call opens a new connection and reads the secret again, so it is safe to call
 * from the parallel submit threads of Nextflow.
 *
 * Requires Java 16+ for {@link UnixDomainSocketAddress}. Nextflow compiles for Java 17.
 */
@CompileStatic
@PackageScope
class WorkloadAgentClient {

    private static final int MAX_REPLY = 64 * 1024

    private static final int NEWLINE = (int) ('\n' as char)

    private final Path socket

    private final Path secretFile

    WorkloadAgentClient(String socket) {
        this.socket = Path.of(socket)
        this.secretFile = Path.of(socket + '.secret')
    }

    /**
     * Request a child identity token from the agent.
     *
     * @return The child identity token
     * @throws IllegalStateException on any failure. The message never quotes the reply, which may hold a token.
     */
    String childIdentity() {
        final secret = readSecret()
        final request = JsonOutput.toJson([op: 'child_identity', secret: secret]) + '\n'
        final String reply
        try( SocketChannel ch = SocketChannel.open(StandardProtocolFamily.UNIX) ) {
            ch.connect(UnixDomainSocketAddress.of(socket))
            final out = ByteBuffer.wrap(request.getBytes(StandardCharsets.UTF_8))
            while( out.hasRemaining() )
                ch.write(out)
            reply = readLine(ch)
        }
        catch( IOException e ) {
            throw new IllegalStateException("Workload identity: child_identity request to agent socket ${socket} failed - ${e}", e)
        }
        return parseToken(reply)
    }

    private String readSecret() {
        final String secret
        try {
            secret = Files.readString(secretFile).trim()
        }
        catch( IOException e ) {
            throw new IllegalStateException("Workload identity: cannot read agent socket secret ${secretFile} - ${e}", e)
        }
        if( !secret )
            throw new IllegalStateException("Workload identity: agent socket secret ${secretFile} is empty")
        return secret
    }

    private static String parseToken(String reply) {
        final Object parsed
        try {
            parsed = new JsonSlurper().parseText(reply)
        }
        catch( RuntimeException ignored ) {
            // do not chain the cause: the parser message may quote the reply
            throw new IllegalStateException("Workload identity: agent socket returned a malformed reply (${reply.length()} chars)")
        }
        if( !(parsed instanceof Map) )
            throw new IllegalStateException("Workload identity: agent socket returned a non-object reply (${reply.length()} chars)")
        final json = (Map) parsed
        final error = json.get('error')
        if( error != null )
            throw new IllegalStateException("Workload identity: agent refused child_identity - ${error}")
        final token = json.get('token')
        if( !(token instanceof String) || !token )
            throw new IllegalStateException("Workload identity: agent reply has no token (keys: ${json.keySet()})")
        return (String) token
    }

    private static String readLine(SocketChannel ch) throws IOException {
        final input = Channels.newInputStream(ch)
        final buf = new ByteArrayOutputStream()
        int b
        while( (b = input.read()) != -1 && b != NEWLINE ) {
            buf.write(b)
            if( buf.size() > MAX_REPLY )
                throw new IOException("reply larger than ${MAX_REPLY} bytes")
        }
        if( buf.size() == 0 )
            throw new IOException("empty reply (connection closed)")
        return buf.toString(StandardCharsets.UTF_8.name())
    }

}
