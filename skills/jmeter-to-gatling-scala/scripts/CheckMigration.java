import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.regex.*;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.*;
import org.xml.sax.helpers.DefaultHandler;

/** Автономная статическая сверка. Запуск из исходника на JDK 17+. */
public class CheckMigration {
    private static final Map<String, String> REQUESTS = Map.ofEntries(
        Map.entry("http", "HTTP/HTTPS"), Map.entry("ws", "WebSocket"), Map.entry("sse", "SSE"),
        Map.entry("jms", "JMS"), Map.entry("jdbc", "JDBC"), Map.entry("kafka", "Kafka"),
        Map.entry("checkTextMessage", "WebSocket"), Map.entry("checkBinaryMessage", "WebSocket"),
        Map.entry("checkMessage", "SSE"), Map.entry("jmsSend", "JMS"), Map.entry("jmsReceive", "JMS"),
        Map.entry("kafkaAck", "Kafka"), Map.entry("kafkaConsume", "Kafka"));
    private static final Set<String> VERBS = Set.of("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS");
    private static final Set<String> REFERENCES = Set.of("JSONPostProcessor.referenceNames",
        "JMESPathExtractor.referenceName", "RegexExtractor.refname", "XPathExtractor.refname",
        "XPath2Extractor.refname", "BoundaryExtractor.refname", "HtmlExtractor.refname");
    private static final Pattern PROP = Pattern.compile("\\$\\{__(?:P|property)\\(([^,)}]+)");
    private static final Pattern SIMPLE_PROP = Pattern.compile("\\$\\{__P\\(([\\w.-]+)(?:,([^(),{}\\\\]*))?\\)}");
    private static final Pattern VARIABLE = Pattern.compile("\\$\\{([\\p{L}_][\\p{L}_0-9.-]*)}");
    private static final Pattern MARK = Pattern.compile("//\\s*jmx\\[([0-9.]+)]\\s*=\\s*\"(.*)\"\\s*");
    private static final Pattern CODE = Pattern.compile("[1-5][0-9]{2}");
    private static final String[] MODES = {"поток", "все потоки", "группа", "все shared", "группа shared"};

    record Entry(String id, Element element, boolean enabled, String owner, List<String> path) {
        String name() { return element.getAttribute("testname"); }
        String type() {
            String type = element.getAttribute("testclass");
            if (type.isEmpty()) type = element.getTagName();
            return type.substring(type.lastIndexOf('.') + 1);
        }
        String kind() {
            if (type().endsWith("ThreadGroup")) return "scenario";
            if (type().equals("TransactionController")) return "group";
            if (!protocol().isEmpty() || type().contains("Sampler"))
                return "request";
            return "label";
        }
        String protocol() {
            String type = type().toLowerCase(Locale.ROOT);
            if (type.startsWith("httpsampler")) return "HTTP/HTTPS";
            if (type.equals("jdbcsampler")) return "JDBC";
            if (Set.of("jmssampler", "publisher", "subscriber", "jmspublisher", "jmssubscriber").contains(type))
                return "JMS";
            if (type.contains("websocket") && type.contains("sampler")) return "WebSocket";
            if ((type.contains("sse") || type.contains("serversentevent")) && type.contains("sampler")) return "SSE";
            if (type.contains("kafka") && (type.contains("sampler") || type.contains("producer")
                    || type.contains("consumer"))) return "Kafka";
            return "";
        }
    }

    record Token(String text, boolean literal, int line) {}
    record Call(String kind, String protocol, String name, String method, String location, List<Token> body) {}
    private final List<Entry> plan = new ArrayList<>();
    private final List<Call> calls = new ArrayList<>();
    private final Map<String, String> marks = new HashMap<>();
    private final Map<String, Call> matches = new HashMap<>();
    private final Map<String, Set<String>> defaults = new HashMap<>();
    private final Set<String> strings = new HashSet<>();
    private final Set<String> saves = new HashSet<>();
    private final Set<String> identifiers = new HashSet<>();
    private final Set<String> dynamic = new HashSet<>();
    private final boolean names;
    private final boolean compare;
    private int issues;
    private int uncertain;
    private int matched;

    CheckMigration(boolean names, boolean compare) {
        this.names = names;
        this.compare = compare;
    }

    static List<Element> children(Element node) {
        List<Element> result = new ArrayList<>();
        for (Node child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof Element element) result.add(element);
        }
        return result;
    }

    static String value(Element node, String key) {
        for (Element child : children(node)) {
            if (key.equals(child.getAttribute("name"))) return child.getTextContent();
        }
        return "";
    }

    private void readPlan(Path path) throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        factory.setAttribute("jdk.xml.maxElementDepth", "512");
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var parser = factory.newDocumentBuilder();
        parser.setErrorHandler(new DefaultHandler());
        Element root;
        try (var in = Files.newInputStream(path)) {
            root = parser.parse(in).getDocumentElement();
        }
        var trees = children(root);
        if (!root.getTagName().equals("jmeterTestPlan") || trees.size() != 1) {
            throw new IllegalArgumentException("Ожидается jmeterTestPlan с одним hashTree");
        }
        walk(trees.get(0), "", true, "", List.of());
        if (plan.isEmpty() || !plan.get(0).type().equals("TestPlan")) {
            throw new IllegalArgumentException("Отсутствует TestPlan");
        }
    }

    private void walk(Element tree, String prefix, boolean enabled, String owner, List<String> parentPath) {
        List<Element> nodes = children(tree);
        if (!tree.getTagName().equals("hashTree") || nodes.size() % 2 != 0)
            throw new IllegalArgumentException("Нарушена пара элемент + hashTree в " + prefix);
        for (int i = 0; i < nodes.size(); i += 2) {
            Element node = nodes.get(i);
            if (node.getTagName().equals("hashTree"))
                throw new IllegalArgumentException("Пустая позиция в " + prefix);
            String id = prefix + (i / 2 + 1);
            boolean active = enabled && !"false".equalsIgnoreCase(node.getAttribute("enabled"));
            List<String> path = new ArrayList<>(parentPath);
            path.add(node.getAttribute("testname"));
            Entry entry = new Entry(id, node, active, owner, List.copyOf(path));
            plan.add(entry);
            walk(nodes.get(i + 1), id + ".", active, entry.kind().equals("request") ? id : owner, path);
        }
    }

    // Строки в телах запросов не должны превращаться в вызовы DSL. Разбираем
    // обычные и тройные строки, посимвольные литералы и вложенные комментарии.
    private List<Token> lex(String source) {
        List<Token> tokens = new ArrayList<>();
        int line = 1;
        int depth = 0;
        int i = 0;
        while (i < source.length()) {
            char ch = source.charAt(i);
            if (ch == '\n') line++;
            if (source.startsWith("/*", i)) {
                depth++;
                i += 2;
            } else if (depth > 0 && source.startsWith("*/", i)) {
                depth--;
                i += 2;
            } else if (depth > 0 || Character.isWhitespace(ch)) {
                i++;
            } else if (source.startsWith("//", i)) {
                int end = source.indexOf('\n', i);
                if (end < 0) end = source.length();
                Matcher marker = MARK.matcher(source.substring(i, end));
                if (marker.matches() && marks.putIfAbsent(marker.group(1), marker.group(2).translateEscapes()) != null)
                    issue(marker.group(1), "повтор метки jmx");
                i = end;
            } else if (ch == '"' || ch == '\'') {
                boolean triple = source.startsWith("\"\"\"", i);
                String quote = triple ? "\"\"\"" : String.valueOf(ch);
                int startLine = line;
                i += quote.length();
                int start = i;
                while (i < source.length() && !source.startsWith(quote, i)) {
                    if (source.charAt(i) == '\n') line++;
                    if (!triple && source.charAt(i) == '\\') i++;
                    i++;
                }
                if (i >= source.length()) throw new IllegalArgumentException("Незакрытая строка Scala, строка " + startLine);
                String content = source.substring(start, i);
                if (!triple) content = content.translateEscapes();
                tokens.add(new Token(content, true, startLine));
                strings.add(content);
                i += quote.length();
            } else if (Character.isJavaIdentifierPart(ch)) {
                int start = i++;
                while (i < source.length() && Character.isJavaIdentifierPart(source.charAt(i))) i++;
                String word = source.substring(start, i);
                tokens.add(new Token(word, false, line));
                identifiers.add(word);
            } else {
                tokens.add(new Token(String.valueOf(ch), false, line));
                i++;
            }
        }
        if (depth != 0) throw new IllegalArgumentException("Незакрытый комментарий Scala");
        return tokens;
    }

    static boolean at(List<Token> tokens, int index, String word) {
        return index >= 0 && index < tokens.size() && !tokens.get(index).literal()
            && tokens.get(index).text().equals(word);
    }

    static boolean literalAt(List<Token> tokens, int index) {
        return index < tokens.size() && tokens.get(index).literal();
    }

    // Выделяем непосредственную цепочку .get(...).check(...) до внешней границы.
    static List<Token> chain(List<Token> tokens, int start) {
        int depth = 0;
        int i = start;
        for (; i < tokens.size(); i++) {
            if (tokens.get(i).literal()) continue;
            String symbol = tokens.get(i).text();
            if (depth == 0 && Set.of(",", ")", "}", "val", "def", ";", "scenario", "http").contains(symbol)) break;
            if (symbol.equals("(") || symbol.equals("{")) depth++;
            if (symbol.equals(")") || symbol.equals("}")) depth--;
        }
        return tokens.subList(start, i);
    }

    private void readScala(Path file, int index) throws IOException {
        List<Token> tokens = lex(Files.readString(file));
        for (int i = 0; i + 2 < tokens.size(); i++) {
            Token fn = tokens.get(i);
            if (fn.literal() || at(tokens, i - 1, "def") || !at(tokens, i + 1, "(")) continue;
            String name = fn.text();
            if ((name.equals("saveAs") || name.equals("set")) && literalAt(tokens, i + 2))
                saves.add(tokens.get(i + 2).text());
            if (name.equals("getOrElse") && at(tokens, i - 1, ".") && at(tokens, i - 2, "props")
                    && at(tokens, i - 3, ".") && at(tokens, i - 4, "sys")
                    && literalAt(tokens, i + 2) && at(tokens, i + 3, ",")
                    && literalAt(tokens, i + 4) && at(tokens, i + 5, ")"))
                defaults.computeIfAbsent(tokens.get(i + 2).text(), ignored -> new HashSet<>())
                    .add(tokens.get(i + 4).text());
            // The bundled helper wraps group(name); its optional arguments follow the literal name.
            if (name.equals("transaction") && at(tokens, i - 1, ".") && at(tokens, i - 2, "LiveMetrics")) {
                if (literalAt(tokens, i + 2) && (at(tokens, i + 3, ")") || at(tokens, i + 3, ","))) {
                    calls.add(new Call("group", "", tokens.get(i + 2).text(), "",
                        "S" + index + ":" + fn.line(), List.of()));
                } else {
                    dynamic.add("group");
                }
                continue;
            }
            String protocol = REQUESTS.getOrDefault(name, "");
            String kind = protocol.isEmpty() ? name : "request";
            if (protocol.isEmpty() && !name.equals("scenario") && !name.equals("group")) continue;
            if (name.equals("http") && at(tokens, i - 2, "LiveMetrics")) continue;
            if (name.equals("sse") && at(tokens, i - 2, "ProtocolMetrics")) continue;
            if (name.equals("checkMessage") && !at(tokens, i - 2, "sse")) continue;
            if ((name.equals("checkTextMessage") || name.equals("checkBinaryMessage")) && !at(tokens, i - 2, "ws"))
                continue;
            boolean additionalArguments = switch (name) {
                case "ws", "sse", "jmsReceive", "kafkaAck", "kafkaConsume" -> at(tokens, i + 3, ",");
                default -> false;
            };
            if (!literalAt(tokens, i + 2) || (!at(tokens, i + 3, ")") && !additionalArguments)) {
                dynamic.add(kind);
                continue;
            }
            String verb = "";
            List<Token> body = List.of();
            if (protocol.equals("HTTP/HTTPS")) {
                body = chain(tokens, i + 4);
                if (at(body, 0, ".") && body.size() > 1) verb = body.get(1).text().toUpperCase(Locale.ROOT);
            }
            calls.add(new Call(kind, protocol, tokens.get(i + 2).text(), verb, "S" + index + ":" + fn.line(), body));
        }
    }

    private static String printable(String text) {
        return text.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")
                .replace("\r", "\\r").replace("\t", "\\t").replaceAll("\\p{Cc}", "?");
    }

    private String label(String name) {
        return names ? " \"" + printable(name) + "\"" : "";
    }

    private void issue(String id, String message) {
        issues++;
        System.out.println("ОШИБКА " + id + " " + message);
    }

    private void review(String id, String message) {
        uncertain++;
        System.out.println("СВЕРИТЬ " + id + " " + message);
    }

    private void match(Entry e, Map<String, Deque<Call>> index) {
        if (e.kind().equals("label")) {
            if (!marks.containsKey(e.id())) review(e.id(), "нет метки // jmx[" + e.id() + "] для элемента без прямого имени DSL");
            else if (!marks.get(e.id()).equals(e.name())) issue(e.id(), "изменено имя в метке");
            else matched++;
            return;
        }
        var queue = index.get(e.kind() + "\0" + e.name());
        if (queue == null || queue.isEmpty()) {
            if (marks.containsKey(e.id())) {
                if (!marks.get(e.id()).equals(e.name())) issue(e.id(), "изменено имя в метке");
                else review(e.id(), "есть метка, вручную проверить имя, протокол и границы действия");
            } else if (dynamic.contains(e.kind()) || strings.contains(e.name()) || e.name().contains("$" + "{"))
                review(e.id(), "нет отдельного вызова с таким именем, проверить обёртку, вычисление или повтор");
            else issue(e.id(), "отсутствует точное имя " + e.kind() + label(e.name()));
            return;
        }
        Call call = queue.stream().filter(candidate -> candidate.protocol().equals(e.protocol())).findFirst()
                .orElse(queue.getFirst());
        queue.remove(call);
        matched++;
        matches.put(e.id(), call);
        System.out.println("ИМЯ " + e.id() + " → " + call.location());
        if (!e.protocol().isEmpty() && !e.protocol().equals(call.protocol()))
            issue(e.id(), "ожидался протокол " + e.protocol() + ", найден " + call.protocol() + " в " + call.location());
        String method = value(e.element(), "HTTPSampler.method").strip().toUpperCase(Locale.ROOT);
        if (e.protocol().equals("HTTP/HTTPS") && VERBS.contains(method)) {
            if (!VERBS.contains(call.method())) review(e.id(), "не удалось извлечь HTTP-метод");
            else if (!method.equals(call.method()))
                issue(e.id(), "ожидался " + method + ", найден " + call.method() + " в " + call.location());
            checkPath(e, call);
        }
    }

    private void checkPath(Entry e, Call call) {
        String expected = value(e.element(), "HTTPSampler.path");
        if (expected.isEmpty()) {
            review(e.id(), "проверить наследование HTTP-пути");
            return;
        }
        String normalized = VARIABLE.matcher(expected).replaceAll("#{$1}");
        List<Token> body = call.body();
        if (normalized.contains("$" + "{") || !normalized.startsWith("/")
                || !at(body, 2, "(") || !literalAt(body, 3) || !at(body, 4, ")")
                || !body.get(3).text().startsWith("/")) {
            review(e.id(), "сверить вычисляемый или абсолютный HTTP-путь в " + call.location());
        } else if (!normalized.equals(body.get(3).text())) {
            issue(e.id(), "HTTP-путь отличается, " + call.location());
        }
    }

    private void checkJsonExtractor(Entry e) {
        if (!e.type().equals("JSONPostProcessor")) return;
        Call call = matches.get(e.owner());
        String ref = value(e.element(), "JSONPostProcessor.referenceNames");
        String path = value(e.element(), "JSONPostProcessor.jsonPathExprs");
        String matchNumber = value(e.element(), "JSONPostProcessor.match_numbers");
        String fallback = value(e.element(), "JSONPostProcessor.defaultValues");
        if (call == null || ref.contains(";") || path.contains(";") || fallback.contains(";")
                || path.contains("$" + "{") || fallback.contains("$" + "{")
                || !"1".equals(matchNumber) || "true".equals(value(e.element(), "JSONPostProcessor.compute_concat"))) {
            review(e.id(), "сверить область, режим выбора и значения JSON Extractor");
            return;
        }
        List<Token> body = call.body();
        for (int i = 0; i + 13 < body.size(); i++) {
            if (at(body, i, "jsonPath") && at(body, i+1, "(") && literalAt(body, i+2) && at(body, i+3, ")")
                    && at(body, i+4, ".") && at(body, i+5, "withDefault") && at(body, i+6, "(")
                    && literalAt(body, i+7) && at(body, i+8, ")") && at(body, i+9, ".")
                    && at(body, i+10, "saveAs") && at(body, i+11, "(") && literalAt(body, i+12)
                    && at(body, i+13, ")") && ref.equals(body.get(i+12).text())) {
                if (!path.equals(body.get(i+2).text()))
                    issue(e.id(), "выражение JSONPath отличается, " + call.location());
                if (!fallback.equals(body.get(i+7).text()))
                    issue(e.id(), "значение по умолчанию JSON Extractor отличается, " + call.location());
                return;
            }
        }
        review(e.id(), "сверить JSONPath, сохранение и значение по умолчанию в " + call.location());
    }

    private void checkAssertion(Entry e) {
        if (!"Assertion.response_code".equals(value(e.element(), "Assertion.test_field"))
                || !"8".equals(value(e.element(), "Assertion.test_type"))) return;
        Call owner = matches.get(e.owner());
        var fields = e.element().getElementsByTagName("stringProp");
        List<String> codes = new ArrayList<>();
        for (int i = 0; i < fields.getLength(); i++) {
            Element field = (Element) fields.item(i);
            if (field.getParentNode().getNodeName().equals("collectionProp")
                    && CODE.matcher(field.getTextContent()).matches()) codes.add(field.getTextContent());
        }
        if (owner == null || codes.size() != 1) {
            review(e.id(), "проверить связь проверки статуса с запросом");
            return;
        }
        List<Token> body = owner.body();
        for (int i = 0; i + 5 < body.size(); i++) {
            if (at(body, i, "status") && at(body, i+1, ".") && at(body, i+2, "is")
                    && at(body, i+3, "(") && at(body, i+5, ")")
                    && CODE.matcher(body.get(i+4).text()).matches()) {
                if (!codes.get(0).equals(body.get(i+4).text()))
                    issue(e.id(), "HTTP-статус в status.is отличается, " + owner.location());
                return;
            }
        }
        review(e.id(), "проверить HTTP-статус в " + owner.location());
    }

    private void dependencies(Entry e, Set<String> properties, Set<String> variables,
                              Map<String, Set<String>> jmxDefaults) {
        var fields = e.element().getElementsByTagName("stringProp");
        for (int i = 0; i < fields.getLength(); i++) {
            Element field = (Element) fields.item(i);
            String text = field.getTextContent();
            Matcher prop = PROP.matcher(text);
            while (prop.find()) properties.add(prop.group(1).strip());
            Matcher simple = SIMPLE_PROP.matcher(text);
            while (simple.find()) {
                String fallback = simple.group(2);
                if (fallback == null) fallback = "1";
                jmxDefaults.computeIfAbsent(simple.group(1), ignored -> new HashSet<>()).add(fallback);
            }
            Matcher variable = VARIABLE.matcher(text);
            while (variable.find()) variables.add(variable.group(1));
            if (REFERENCES.contains(field.getAttribute("name"))) {
                for (String ref : text.split(";")) {
                    if (ref.isBlank()) continue;
                    System.out.println("ИЗВЛЕЧЕНИЕ " + e.id() + label(ref));
                    if (compare && !saves.contains(ref))
                        review(e.id(), "нет явного saveAs/set для извлечения" + label(ref));
                    else if (compare && matches.containsKey(e.owner())) {
                        List<Token> body = matches.get(e.owner()).body();
                        if (body.stream().noneMatch(token -> token.literal() && token.text().equals(ref)))
                            review(e.id(), "сохранение обнаружено вне прямой цепочки запроса" + label(ref));
                    }
                }
            }
        }
    }

    private String detail(Entry e) {
        if (e.type().equals("ConstantThroughputTimer")) {
            String mode = value(e.element(), "calcMode").strip();
            String modeName = mode.matches("[0-4]") ? MODES[Integer.parseInt(mode)] : "проверить режим";
            String target = value(e.element(), "throughput").strip();
            for (Element child : children(e.element())) {
                if (child.getTagName().equals("doubleProp") && valueOfTag(child,"name").equals("throughput"))
                    target = valueOfTag(child, "value");
            }
            String rate = target.matches("[0-9]+([.][0-9]+)?") ? target + "/мин" : "выражение/не задано";
            return " (" + modeName + ", " + rate + ")";
        }
        if (e.kind().equals("request")) {
            String protocol = e.protocol().isEmpty() ? "уточнить" : e.protocol();
            String method = value(e.element(), "HTTPSampler.method");
            return " [протокол: " + protocol + "]"
                    + (protocol.equals("HTTP/HTTPS") && VERBS.contains(method) ? " " + method : "");
        }
        return "";
    }

    static String valueOfTag(Element element, String name) {
        Node node = element.getElementsByTagName(name).item(0);
        return node == null ? "" : node.getTextContent();
    }

    private void checkModule(Entry module) {
        List<String> reference = new ArrayList<>();
        for (Element field : children(module.element())) {
            if (field.getTagName().equals("collectionProp")
                    && field.getAttribute("name").equals("ModuleController.node_path")) {
                for (Element step : children(field)) reference.add(step.getTextContent());
            }
        }
        List<String> withoutRoot = !reference.isEmpty() && reference.get(0).equals("Test Plan")
                ? reference.subList(1, reference.size()) : List.of();
        List<Entry> targets = plan.stream()
                .filter(entry -> entry.path().equals(reference) || entry.path().equals(withoutRoot)).toList();
        if (targets.size() != 1 || !targets.get(0).enabled()) {
            review(module.id(), "цель модуля отсутствует, неоднозначна или выключена, сверить полный путь");
            return;
        }
        Entry target = targets.get(0);
        var protocols = new TreeSet<String>();
        String prefix = target.id() + ".";
        for (Entry entry : plan) {
            if (!entry.enabled() || !(entry.id().equals(target.id()) || entry.id().startsWith(prefix))) continue;
            if (entry.kind().equals("request"))
                protocols.add(entry.protocol().isEmpty() ? "уточнить" : entry.protocol());
            if (entry.type().equals("ModuleController") || entry.type().equals("IncludeController"))
                protocols.add("вложенное подключение");
        }
        System.out.println("МОДУЛЬ " + module.id() + " → " + target.id() + " [протоколы ветви: "
                + (protocols.isEmpty() ? "сэмплеры не найдены" : String.join(", ", protocols)) + "]");
        review(module.id(), "проверить порядок, кратность и протоколы вызовов после развёртывания");
    }

    private int audit() {
        Map<String, Deque<Call>> index = new HashMap<>();
        for (Call c : calls) index.computeIfAbsent(c.kind() + "\0" + c.name(), ignored -> new ArrayDeque<>()).add(c);
        Set<String> properties = new TreeSet<>();
        Set<String> variables = new TreeSet<>();
        Map<String, Set<String>> jmxDefaults = new TreeMap<>();
        Set<String> seen = new HashSet<>();
        Set<String> activeIds = new HashSet<>();
        Map<String, Integer> counts = new TreeMap<>();
        int timers = 0;
        for (Entry e : plan) {
            System.out.println((e.enabled() ? "УЗЕЛ " : "ВЫКЛ ") + e.id() + " " + printable(e.type())
                    + label(e.name()) + detail(e));
            if (!e.enabled()) continue;
            activeIds.add(e.id());
            counts.merge(e.kind(), 1, Integer::sum);
            if (e.type().equals("ConstantThroughputTimer")) timers++;
            if (compare) {
                if (!e.kind().equals("label") && !seen.add(e.kind() + "\0" + e.protocol() + "\0" + e.name()))
                    review(e.id(), "повтор имени, проверить путь и агрегацию");
                match(e, index);
                if (e.type().equals("ResponseAssertion")) checkAssertion(e);
                checkJsonExtractor(e);
                if (e.type().equals("CSVDataSet") && !identifiers.contains("feed"))
                    review(e.id(), "проверить источник данных, нет явного feed");
                if (e.type().equals("BackendListener"))
                    review(e.id(), "подтвердить доставку метрик во время прогона");
            }
            if (e.type().equals("ModuleController"))
                checkModule(e);
            else if (e.type().equals("IncludeController") || e.type().equals("TestFragmentController")
                    || e.type().startsWith("JSR223") || e.type().contains("BeanShell")
                    || (e.element().getTagName().contains(".") && e.protocol().isEmpty()))
                review(e.id(), "вручную проверить подключение, код или плагин");
            if (e.kind().equals("request") && e.protocol().isEmpty())
                review(e.id(), "вручную определить протокол по реализации, параметрам и зависимостям");
            dependencies(e, properties, variables, jmxDefaults);
        }
        for (var queue : index.values()) {
            for (Call call : queue)
                issue(call.location(), "лишнее или переименованное имя " + call.kind() + label(call.name()));
        }
        for (String id : marks.keySet())
            if (!activeIds.contains(id)) review(id, "метка вне активного дерева");
        for (String key : properties) {
            if (names) System.out.println("СВОЙСТВО" + label(key));
            if (compare && !strings.contains(key)) review("JMX", "не найден ключ свойства в строках Scala" + label(key));
            else if (compare && jmxDefaults.containsKey(key)) {
                Set<String> original = jmxDefaults.get(key);
                Set<String> target = defaults.getOrDefault(key, Set.of());
                if (original.size() == 1 && target.size() == 1 && !original.equals(target))
                    issue("JMX", "отличается значение по умолчанию для свойства" + label(key));
                else if (original.size() != 1 || target.size() != 1)
                    review("JMX", "сверить значения по умолчанию и места чтения свойства" + label(key));
            }
        }
        for (String key : variables) {
            if (names) System.out.println("ПЕРЕМЕННАЯ" + label(key));
        }
        if (compare && timers > 0)
            review("JMX", "сопоставить таймеры с точками ожидания и реальными окнами RPS");
        if (compare && !dynamic.isEmpty()) review("Scala", "вычисляемые имена " + dynamic);
        if (counts.getOrDefault("scenario", 0) == 0 || counts.getOrDefault("request", 0) == 0)
            review("JMX", "не распознаны активные группы или сэмплеры");
        System.out.printf("Активно %d из %d, %s, CTT=%d, свойств=%d, переменных=%d%n",
                activeIds.size(), plan.size(), counts, timers, properties.size(), variables.size());
        if (!compare) return 0;
        System.out.printf("Совпало меток=%d, ошибок=%d, сверить=%d%n", matched, issues, uncertain);
        System.out.println("Статическая сверка. Выполнение, область действия, полнота параметров и метрики требуют отдельной проверки.");
        return issues > 0 ? 1 : uncertain > 0 ? 3 : 0;
    }

    private static int run(String[] args) throws Exception {
        var argv = new ArrayList<>(List.of(args));
        boolean names = argv.remove("--names");
        if (argv.isEmpty() || argv.contains("--help")) {
            System.out.println("java CheckMigration.java [--names] plan.jmx [Simulation.scala | каталог | ...]");
            return argv.contains("--help") ? 0 : 2;
        }
        var check = new CheckMigration(names, argv.size() > 1);
        check.readPlan(Path.of(argv.remove(0)));
        Set<Path> files = new LinkedHashSet<>();
        for (String input : argv) {
            Path path = Path.of(input).toAbsolutePath().normalize();
            if (Files.isDirectory(path)) {
                try (var paths = Files.walk(path)) {
                    paths.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                        .filter(p -> p.toString().endsWith(".scala")).sorted().forEach(files::add);
                }
            } else if (input.endsWith(".scala") && Files.isRegularFile(path)) files.add(path);
            else throw new IllegalArgumentException("Укажите существующий файл Scala или каталог");
        }
        if (check.compare && files.isEmpty()) throw new IllegalArgumentException("В каталоге нет исходников Scala");
        int index = 0;
        for (Path file : files) {
            index++;
            System.out.println("S" + index + check.label(file.getFileName().toString()));
            check.readScala(file, index);
        }
        return check.audit();
    }

    public static void main(String[] args) {
        try {
            System.exit(run(args));
        } catch (Exception ex) {
            System.err.println("Проверка прервана (" + ex.getClass().getSimpleName()
                    + "). Проверьте пути, структуру JMX без DTD, UTF-8 и синтаксис Scala.");
            System.exit(2);
        }
    }
}
