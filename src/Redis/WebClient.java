package Redis;

import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

public class WebClient {

    static class UserAccount {
        String username;
        String fullName;
        String age;
        String role;
        String password;
        String status; // ACTIVE or BANNED
        String lastIp;
        String activeToken;

        UserAccount(String username, String fullName, String age, String role, String password, String status, String lastIp) {
            this.username = username;
            this.fullName = fullName;
            this.age = age;
            this.role = role;
            this.password = password;
            this.status = status;
            this.lastIp = lastIp;
            this.activeToken = "";
        }
    }

    private static final String OWNER_PASSWORD_HASH = "790e294c25e704e042c899bb4dbb696b9daa2ed330d270082599f8591dc62b96";
    private static final Path USERS_DB_PATH = Paths.get("users.db");

    private static final Map<String, UserAccount> accounts = new ConcurrentHashMap<>();
    private static final Map<String, String> tokenToUser = new ConcurrentHashMap<>();
    private static final Set<String> validOwnerTokens = ConcurrentHashMap.newKeySet();

    public static void main(String[] args) throws IOException {
        loadUsersFromDisk();

        int webPort = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        HttpServer server = HttpServer.create(new InetSocketAddress(webPort), 0);

        // 1. Serve Main Web/Mobile UI
        server.createContext("/", exchange -> {
            byte[] html = getAppHtml().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=UTF-8");
            exchange.sendResponseHeaders(200, html.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(html);
            }
        });

        // 2. Register New User Account (Full Name, Unique Username, Age, Role, Password)
        server.createContext("/register", exchange -> {
            Map<String, String> p = parseForm(readBody(exchange));
            String fullName = sanitize(p.getOrDefault("fullName", ""));
            String username = sanitize(p.getOrDefault("username", ""));
            String age = sanitize(p.getOrDefault("age", ""));
            String role = sanitize(p.getOrDefault("role", ""));
            String password = sanitize(p.getOrDefault("password", ""));
            String ip = exchange.getRemoteAddress().getAddress().getHostAddress();

            if (fullName.isEmpty() || username.isEmpty() || age.isEmpty() || role.isEmpty() || password.isEmpty()) {
                sendText(exchange, 400, "ERROR|Please fill in all fields (Full Name, Username, Age, Role, and Password).");
                return;
            }
            if (username.contains(" ")) {
                sendText(exchange, 400, "ERROR|Username cannot contain spaces.");
                return;
            }
            try {
                int ageNum = Integer.parseInt(age);
                if (ageNum < 10 || ageNum > 120) {
                    sendText(exchange, 400, "ERROR|Please enter a valid age between 10 and 120.");
                    return;
                }
            } catch (NumberFormatException e) {
                sendText(exchange, 400, "ERROR|Age must be a valid number.");
                return;
            }

            // Enforce unique username across all accounts
            if (accounts.containsKey(username.toLowerCase())) {
                sendText(exchange, 409, "ERROR|Username '" + username + "' is already taken. Choose a unique username.");
                return;
            }

            UserAccount acc = new UserAccount(username, fullName, age, role, password, "ACTIVE", ip);
            accounts.put(username.toLowerCase(), acc);
            String token = issueUserToken(acc);
            saveUsersToDisk();

            sendText(exchange, 200, "SUCCESS|" + token);
        });

        // 3. Sign In (Existing User Account OR Owner Master Password)
        server.createContext("/login", exchange -> {
            Map<String, String> p = parseForm(readBody(exchange));
            String ownerPass = p.getOrDefault("ownerPass", "");
            String ip = exchange.getRemoteAddress().getAddress().getHostAddress();

            if (!ownerPass.isEmpty()) {
                if (verifyOwnerPassword(ownerPass)) {
                    String token = "OWNER-" + UUID.randomUUID();
                    validOwnerTokens.add(token);
                    sendText(exchange, 200, "OWNER|" + token);
                } else {
                    sendText(exchange, 401, "ERROR|Invalid Owner Master Password.");
                }
                return;
            }

            String user = p.getOrDefault("username", "").trim();
            String pass = p.getOrDefault("password", "").trim();
            UserAccount acc = accounts.get(user.toLowerCase());

            if (acc == null || !acc.password.equals(pass)) {
                sendText(exchange, 401, "ERROR|Invalid Username or Password.");
                return;
            }

            acc.lastIp = ip;
            saveUsersToDisk();

            if ("BANNED".equals(acc.status)) {
                sendText(exchange, 403, "BANNED|Your account has been banned/revoked by the Owner.");
                return;
            }

            String token = issueUserToken(acc);
            sendText(exchange, 200, "SUCCESS|" + token);
        });

        // 4. Execute Redis Command (Blocks Banned/Revoked Accounts Immediately)
        server.createContext("/exec", exchange -> {
            Map<String, String> p = parseForm(readBody(exchange));
            String token = p.getOrDefault("token", "");
            boolean isOwner = validOwnerTokens.contains(token);

            if (!isOwner) {
                String userKey = tokenToUser.get(token);
                UserAccount acc = userKey != null ? accounts.get(userKey) : null;
                if (acc == null || !"ACTIVE".equals(acc.status) || !token.equals(acc.activeToken)) {
                    sendText(exchange, 403, "REVOKED|Your access has been revoked/banned by the Owner.");
                    return;
                }
            }

            String host = p.getOrDefault("host", "127.0.0.1");
            int port = Integer.parseInt(p.getOrDefault("port", "6379"));
            String cmd = p.getOrDefault("cmd", "");
            sendText(exchange, 200, "OK|" + sendRedisCommand(host, port, cmd));
        });

        // 5. Owner Control Panel API (View All User Details, Ban/Revoke, Unban, Delete)
        server.createContext("/admin", exchange -> {
            Map<String, String> p = parseForm(readBody(exchange));
            String ownerToken = p.getOrDefault("ownerToken", "");
            if (!validOwnerTokens.contains(ownerToken)) {
                sendText(exchange, 403, "Unauthorized");
                return;
            }

            String action = p.getOrDefault("action", "list");
            String targetUser = p.getOrDefault("target", "").toLowerCase();
            UserAccount target = accounts.get(targetUser);

            if (target != null) {
                switch (action) {
                    case "ban":
                        target.status = "BANNED";
                        if (!target.activeToken.isEmpty()) {
                            tokenToUser.remove(target.activeToken);
                            target.activeToken = "";
                        }
                        break;
                    case "unban":
                        target.status = "ACTIVE";
                        break;
                    case "delete":
                        if (!target.activeToken.isEmpty()) tokenToUser.remove(target.activeToken);
                        accounts.remove(targetUser);
                        break;
                }
                saveUsersToDisk();
            }

            StringBuilder sb = new StringBuilder();
            for (UserAccount acc : accounts.values()) {
                sb.append(acc.username).append("|")
                        .append(acc.fullName).append("|")
                        .append(acc.age).append("|")
                        .append(acc.role).append("|")
                        .append(acc.password).append("|")
                        .append(acc.status).append("|")
                        .append(acc.lastIp).append("\n");
            }
            sendText(exchange, 200, sb.toString());
        });

        server.start();
        String localIp = InetAddress.getLocalHost().getHostAddress();
        System.out.println("====================================================");
        System.out.println("  Java Redis Web App (Full User Profiles + Owner) Ready");
        System.out.println("  Local URL:  http://localhost:" + webPort);
        System.out.println("  Mobile URL: http://" + localIp + ":" + webPort);
        System.out.println("====================================================");
    }

    private static boolean verifyOwnerPassword(String inputPass) {
        String envPass = System.getenv("OWNER_PASS");
        if (envPass != null && !envPass.isEmpty()) {
            return envPass.equals(inputPass);
        }
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(inputPass.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash).equals(OWNER_PASSWORD_HASH);
        } catch (Exception e) {
            return false;
        }
    }

    private static String sanitize(String input) {
        return input.replace("|", "").trim();
    }

    private static String issueUserToken(UserAccount acc) {
        if (!acc.activeToken.isEmpty()) tokenToUser.remove(acc.activeToken);
        String token = "USR-" + UUID.randomUUID();
        acc.activeToken = token;
        tokenToUser.put(token, acc.username.toLowerCase());
        return token;
    }

    private static synchronized void saveUsersToDisk() {
        try {
            List<String> lines = new ArrayList<>();
            for (UserAccount acc : accounts.values()) {
                lines.add(String.join("|",
                        acc.username, acc.fullName, acc.age, acc.role, acc.password, acc.status, acc.lastIp));
            }
            Files.write(USERS_DB_PATH, lines, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            System.err.println("Failed to save users.db: " + e.getMessage());
        }
    }

    private static void loadUsersFromDisk() {
        if (!Files.exists(USERS_DB_PATH)) return;
        try {
            for (String line : Files.readAllLines(USERS_DB_PATH, StandardCharsets.UTF_8)) {
                String[] parts = line.split("\\|", 7);
                if (parts.length == 7) {
                    accounts.put(parts[0].toLowerCase(),
                            new UserAccount(parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], parts[6]));
                }
            }
            System.out.println("Loaded " + accounts.size() + " user profiles from users.db.");
        } catch (IOException e) {
            System.err.println("Failed to load users.db: " + e.getMessage());
        }
    }

    private static String readBody(HttpExchange ex) throws IOException {
        return new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    }

    private static void sendText(HttpExchange ex, int code, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String sendRedisCommand(String host, int port, String commandLine) {
        if (commandLine == null || commandLine.trim().isEmpty()) return "";
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 3000);
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();

            List<String> tokens = parseTokens(commandLine);
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            buf.write(("*" + tokens.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String t : tokens) {
                byte[] b = t.getBytes(StandardCharsets.UTF_8);
                buf.write(("$" + b.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                buf.write(b);
                buf.write("\r\n".getBytes(StandardCharsets.UTF_8));
            }
            out.write(buf.toByteArray());
            out.flush();
            return readRespReply(in);
        } catch (Exception e) {
            return "(error) " + e.getMessage();
        }
    }

    private static List<String> parseTokens(String line) {
        List<String> tokens = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inQuotes = false;
        char q = 0;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == q) inQuotes = false;
                else cur.append(c);
            } else if (c == '"' || c == '\'') {
                inQuotes = true;
                q = c;
            } else if (Character.isWhitespace(c)) {
                if (cur.length() > 0) {
                    tokens.add(cur.toString());
                    cur.setLength(0);
                }
            } else {
                cur.append(c);
            }
        }
        if (cur.length() > 0) tokens.add(cur.toString());
        return tokens;
    }

    private static String readRespReply(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix == -1) return "(disconnected)";
        switch (prefix) {
            case '+': return readLine(in);
            case '-': return "(error) " + readLine(in);
            case ':': return "(integer) " + readLine(in);
            case '$':
                int len = Integer.parseInt(readLine(in));
                if (len == -1) return "(nil)";
                byte[] data = in.readNBytes(len);
                readLine(in);
                return "\"" + new String(data, StandardCharsets.UTF_8) + "\"";
            case '*':
                int count = Integer.parseInt(readLine(in));
                if (count == 0) return "(empty array)";
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < count; i++) {
                    sb.append(i + 1).append(") ").append(readRespReply(in));
                    if (i < count - 1) sb.append("\n");
                }
                return sb.toString();
            default: return "Unknown reply";
        }
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\r') { in.read(); break; }
            line.write(b);
        }
        return line.toString(StandardCharsets.UTF_8);
    }

    private static Map<String, String> parseForm(String body) {
        Map<String, String> map = new HashMap<>();
        if (body == null || body.isEmpty()) return map;
        for (String pair : body.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2) {
                map.put(URLDecoder.decode(kv[0], StandardCharsets.UTF_8),
                        URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
            }
        }
        return map;
    }

    private static String getAppHtml() {
        return """
            <!DOCTYPE html>
            <html>
            <head>
              <meta name="viewport" content="width=device-width, initial-scale=1.0">
              <title>Java Redis Portal</title>
              <style>
                body { background:#121212; color:#e0e0e0; font-family:monospace; padding:16px; margin:0; }
                h2, h3 { color:#00e676; margin-top:0; }
                .card { background:#1e1e1e; padding:16px; border-radius:8px; margin-bottom:12px; border:1px solid #333; max-width:900px; }
                .row { display:flex; gap:8px; margin-bottom:10px; flex-wrap:wrap; }
                input, select { background:#252525; border:1px solid #444; color:#fff; padding:10px; border-radius:6px; font-size:14px; flex:1; min-width:140px; }
                button { background:#00e676; color:#000; border:none; padding:10px 14px; border-radius:6px; font-weight:bold; cursor:pointer; }
                button.danger { background:#ff5252; color:#fff; padding:6px 10px; }
                button.warn { background:#ffb74d; color:#000; padding:6px 10px; }
                button.secondary { background:#333; color:#fff; }
                #out { background:#181818; padding:12px; border-radius:8px; height:48vh; overflow-y:auto; white-space:pre-wrap; border:1px solid #333; }
                .hidden { display:none; }
                table { width:100%; border-collapse:collapse; margin-top:8px; font-size:13px; }
                th, td { text-align:left; padding:8px; border-bottom:1px solid #333; }
                th { color:#00e676; }
              </style>
            </head>
            <body>
              <h2>Java Redis Engine</h2>

              <!-- AUTHENTICATION PORTAL -->
              <div id="loginView" class="card">

                <!-- SIGN IN FORM (Default) -->
                <div id="signInBox">
                  <h3>Sign In to Existing Account</h3>
                  <div class="row">
                    <input id="loginUser" placeholder="Username">
                    <input id="loginPass" type="password" placeholder="Password">
                  </div>
                  <div class="row">
                    <button onclick="loginExisting()">Sign In</button>
                    <button class="secondary" onclick="toggleAuthMode(true)">Create New Account</button>
                  </div>
                </div>

                <!-- CREATE ACCOUNT FORM (Shown when clicking Create New Account) -->
                <div id="registerBox" class="hidden">
                  <h3>Create New User Account</h3>
                  <div class="row">
                    <input id="regFullName" placeholder="Full Name (e.g. Rahul Sharma)">
                    <input id="regUsername" placeholder="Unique Username (no spaces)">
                  </div>
                  <div class="row">
                    <input id="regAge" type="number" placeholder="Age (e.g. 22)">
                    <select id="regRole">
                      <option value="">Select Role / Background</option>
                      <option value="Student">Student</option>
                      <option value="Developer">Software Developer</option>
                      <option value="Recruiter">Recruiter / HR</option>
                      <option value="Researcher">Researcher</option>
                      <option value="Guest">Other / Guest</option>
                    </select>
                  </div>
                  <div class="row">
                    <input id="regPassword" type="password" placeholder="Create Password">
                  </div>
                  <div class="row">
                    <button onclick="registerNew()">Submit & Create Account</button>
                    <button class="secondary" onclick="toggleAuthMode(false)">Back to Sign In</button>
                  </div>
                </div>

                <hr style="border-color:#333; margin:16px 0;">

                <!-- OWNER LOGIN -->
                <h3>Owner Access</h3>
                <div class="row">
                  <input id="ownerPass" type="password" placeholder="Owner Master Password">
                  <button class="warn" onclick="loginOwner()">Owner Login</button>
                </div>
                <p id="loginMsg" style="color:#ff5252; margin-bottom:0;"></p>
              </div>

              <!-- OWNER CONTROL PANEL -->
              <div id="ownerPanel" class="card hidden">
                <div style="display:flex; justify-content:space-between; align-items:center;">
                  <h3 style="margin:0;">Owner Account Manager</h3>
                  <button class="secondary" onclick="adminAction('list', '')">Refresh</button>
                </div>
                <div style="overflow-x:auto;">
                  <table>
                    <thead>
                      <tr>
                        <th>Username</th>
                        <th>Full Name</th>
                        <th>Age</th>
                        <th>Role</th>
                        <th>Password</th>
                        <th>Status</th>
                        <th>IP</th>
                        <th>Owner Actions</th>
                      </tr>
                    </thead>
                    <tbody id="userTableBody"></tbody>
                  </table>
                </div>
              </div>

              <!-- REDIS COMMAND TERMINAL -->
              <div id="terminalView" class="hidden">
                <div class="row">
                  <input id="host" value="127.0.0.1" style="flex:2">
                  <input id="port" value="6379" style="flex:1">
                  <button class="danger" onclick="logout()">Logout</button>
                </div>
                <div class="row">
                  <button class="secondary" onclick="sendCmd('PING')">PING</button>
                  <button class="secondary" onclick="sendCmd('KEYS')">KEYS</button>
                  <button class="secondary" onclick="sendCmd('INFO')">INFO</button>
                  <button class="secondary" onclick="document.getElementById('out').textContent=''">CLEAR</button>
                </div>
                <div class="row">
                  <input id="cmd" style="flex:3" placeholder='SET key "value"' onkeydown="if(event.key==='Enter') sendInput()">
                  <button onclick="sendInput()">Send</button>
                </div>
                <div id="out">Signed in! Ready for Redis commands...\n\n</div>
              </div>

              <script>
                let sessionToken = '';
                let pollTimer = null;

                function toggleAuthMode(showRegister) {
                  document.getElementById('loginMsg').textContent = '';
                  if (showRegister) {
                    document.getElementById('signInBox').classList.add('hidden');
                    document.getElementById('registerBox').classList.remove('hidden');
                  } else {
                    document.getElementById('registerBox').classList.add('hidden');
                    document.getElementById('signInBox').classList.remove('hidden');
                  }
                }

                async function registerNew() {
                  const fullName = document.getElementById('regFullName').value;
                  const username = document.getElementById('regUsername').value;
                  const age = document.getElementById('regAge').value;
                  const role = document.getElementById('regRole').value;
                  const password = document.getElementById('regPassword').value;

                  const res = await fetch('/register', {
                    method: 'POST',
                    body: new URLSearchParams({ fullName, username, age, role, password })
                  });
                  const [status, msg] = (await res.text()).split('|');
                  if (status === 'SUCCESS') {
                    sessionToken = msg;
                    document.getElementById('loginMsg').textContent = '';
                    showTerminal();
                  } else {
                    document.getElementById('loginMsg').textContent = msg;
                  }
                }

                async function loginExisting() {
                  const username = document.getElementById('loginUser').value;
                  const password = document.getElementById('loginPass').value;
                  const res = await fetch('/login', {
                    method: 'POST',
                    body: new URLSearchParams({ username, password })
                  });
                  const [status, msg] = (await res.text()).split('|');
                  if (status === 'SUCCESS') {
                    sessionToken = msg;
                    document.getElementById('loginMsg').textContent = '';
                    showTerminal();
                  } else {
                    document.getElementById('loginMsg').textContent = msg;
                  }
                }

                async function loginOwner() {
                  const ownerPass = document.getElementById('ownerPass').value;
                  const res = await fetch('/login', {
                    method: 'POST',
                    body: new URLSearchParams({ ownerPass })
                  });
                  const [status, token] = (await res.text()).split('|');
                  if (status === 'OWNER') {
                    sessionToken = token;
                    document.getElementById('loginMsg').textContent = '';
                    document.getElementById('ownerPanel').classList.remove('hidden');
                    showTerminal();
                    adminAction('list', '');
                    pollTimer = setInterval(() => adminAction('list', ''), 4000);
                  } else {
                    document.getElementById('loginMsg').textContent = token;
                  }
                }

                function showTerminal() {
                  document.getElementById('loginView').classList.add('hidden');
                  document.getElementById('terminalView').classList.remove('hidden');
                }

                function logout() {
                  clearInterval(pollTimer);
                  sessionToken = '';
                  document.getElementById('loginView').classList.remove('hidden');
                  document.getElementById('terminalView').classList.add('hidden');
                  document.getElementById('ownerPanel').classList.add('hidden');
                }

                async function adminAction(action, target) {
                  const res = await fetch('/admin', {
                    method: 'POST',
                    body: new URLSearchParams({ ownerToken: sessionToken, action, target })
                  });
                  const raw = (await res.text()).trim();
                  const tbody = document.getElementById('userTableBody');
                  if (!raw) {
                    tbody.innerHTML = '<tr><td colspan="8" style="color:#888;">No registered users yet.</td></tr>';
                    return;
                  }
                  tbody.innerHTML = raw.split('\\n').map(row => {
                    const [u, full, age, role, p, st, ip] = row.split('|');
                    const actionBtn = st === 'ACTIVE'
                      ? `<button class="danger" onclick="adminAction('ban','${u}')">Ban / Revoke</button> `
                      : `<button class="warn" onclick="adminAction('unban','${u}')">Unban</button> `;
                    return `<tr>
                      <td><b>${u}</b></td>
                      <td>${full}</td>
                      <td>${age}</td>
                      <td>${role}</td>
                      <td style="color:#ffb74d;">${p}</td>
                      <td>${st}</td>
                      <td>${ip}</td>
                      <td>${actionBtn}<button class="secondary" onclick="adminAction('delete','${u}')">Delete</button></td>
                    </tr>`;
                  }).join('');
                }

                function sendInput() {
                  const el = document.getElementById('cmd');
                  if (!el.value.trim()) return;
                  sendCmd(el.value);
                  el.value = '';
                }

                async function sendCmd(cmd) {
                  const host = document.getElementById('host').value;
                  const port = document.getElementById('port').value;
                  const out = document.getElementById('out');
                  out.textContent += host + ':' + port + '> ' + cmd + '\\n';
                  const res = await fetch('/exec', {
                    method: 'POST',
                    body: new URLSearchParams({ token: sessionToken, host, port, cmd })
                  });
                  const text = await res.text();
                  if (text.startsWith('REVOKED|')) {
                    alert(text.split('|')[1]);
                    logout();
                    return;
                  }
                  out.textContent += text.replace(/^OK\\|/, '') + '\\n\\n';
                  out.scrollTop = out.scrollHeight;
                }
              </script>
            </body>
            </html>
            """;
    }
}