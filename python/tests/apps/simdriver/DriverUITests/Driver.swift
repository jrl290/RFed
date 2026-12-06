import XCTest

/// Drives the Retichat app in a simulator or on a device with no hand on it: runs the
/// actions against the app (already running, started so that its console is kept) and
/// prints what it saw between DRIVER-OUT-BEGIN and DRIVER-OUT-END.
///
/// In a simulator the actions are in cmds.json and what it saw also goes to out.txt, in
/// the folder DRIVER_DIR names, which drive.sh hands over. A test runner on a device
/// cannot read a folder of the test computer, so ipad.sh hands the actions over in
/// DRIVER_CMDS instead, and a `shot` is kept in the test's result bundle.
///
/// It is the driver of test-harnesses/staging/simdriver, with the folder taken from
/// the environment and four more actions: alert, count, texts, back.
final class Driver: XCTestCase {
    static let dir = ProcessInfo.processInfo.environment["DRIVER_DIR"] ?? ""
    static let given = ProcessInfo.processInfo.environment["DRIVER_CMDS"]
    var out = ""
    func say(_ s: String) { out += s + "\n" }

    func query(_ app: XCUIApplication, _ c: [String: Any]) -> XCUIElementQuery {
        let q: XCUIElementQuery
        switch c["type"] as? String ?? "any" {
        case "button": q = app.buttons
        case "field": q = app.textFields
        case "secure": q = app.secureTextFields
        case "textView": q = app.textViews
        case "cell": q = app.cells
        case "text": q = app.staticTexts
        case "switch": q = app.switches
        case "tab": q = app.tabBars.buttons
        case "nav": q = app.navigationBars.buttons
        default: q = app.descendants(matching: .any)
        }
        if let label = c["label"] as? String {
            return q.matching(NSPredicate(format: "label == %@ OR identifier == %@", label, label))
        }
        if let ph = c["placeholder"] as? String {
            return q.matching(NSPredicate(format: "placeholderValue == %@", ph))
        }
        if let contains = c["contains"] as? String {
            return q.matching(NSPredicate(format: "label CONTAINS[c] %@ OR value CONTAINS[c] %@", contains, contains))
        }
        return q
    }

    func element(_ app: XCUIApplication, _ c: [String: Any]) -> XCUIElement {
        query(app, c).element(boundBy: c["index"] as? Int ?? 0)
    }

    func testRun() throws {
        print("DRIVER-START")
        guard let data = Self.given.map({ Data($0.utf8) }) ?? FileManager.default.contents(atPath: Self.dir + "/cmds.json") else {
            XCTFail("DRIVER has no actions: DRIVER_CMDS, or cmds.json in DRIVER_DIR (drive.sh and ipad.sh hand them over)"); return
        }
        let cmds = try JSONSerialization.jsonObject(with: data) as! [[String: Any]]
        let app = XCUIApplication(bundleIdentifier: "com.newendian.Retichat")
        app.activate()
        defer {
            if Self.given == nil {
                do { try out.write(toFile: Self.dir + "/out.txt", atomically: true, encoding: .utf8) }
                catch { print("DRIVER-WRITE-FAILED \(error)") }
            }
            print("DRIVER-OUT-BEGIN\n" + out + "\nDRIVER-OUT-END")
        }
        for (i, c) in cmds.enumerated() {
            let op = c["op"] as? String ?? ""
            let timeout = c["timeout"] as? Double ?? 8
            let named = c["label"] ?? c["contains"] ?? c["placeholder"] ?? ""
            switch op {
            case "tap":
                let e = element(app, c)
                guard e.waitForExistence(timeout: timeout) else { say("#\(i) tap MISSING \(named)"); return }
                e.tap(); say("#\(i) tap ok \(named)")
            case "tapXY":
                app.coordinate(withNormalizedOffset: CGVector(dx: c["x"] as! Double, dy: c["y"] as! Double)).tap()
                say("#\(i) tapXY ok")
            case "type":
                if c["label"] != nil || c["contains"] != nil || c["type"] != nil || c["placeholder"] != nil {
                    let e = element(app, c)
                    guard e.waitForExistence(timeout: timeout) else { say("#\(i) type MISSING \(named)"); return }
                    e.tap()
                    if c["clear"] as? Bool == true, let v = e.value as? String, !v.isEmpty {
                        e.typeText(String(repeating: XCUIKeyboardKey.delete.rawValue, count: v.count))
                    }
                    e.typeText(c["text"] as! String)
                } else {
                    app.typeText(c["text"] as! String)
                }
                say("#\(i) type ok")
            case "wait":
                let e = element(app, c)
                let ok = e.waitForExistence(timeout: timeout)
                say("#\(i) wait \(ok ? "found" : "MISSING") \(named)")
                if !ok && (c["required"] as? Bool ?? true) { return }
            case "count":
                // How many elements match: whether something shows once.
                say("#\(i) count \(query(app, c).count) \(named)")
            case "texts":
                // Every text on the screen, in the order the screen has them.
                let labels = app.staticTexts.allElementsBoundByIndex.map { $0.label }
                say("#\(i) texts:\n" + labels.joined(separator: "\n"))
            case "alert":
                // A system alert (the first start asks about notifications): press one of its buttons.
                let button = XCUIApplication(bundleIdentifier: "com.apple.springboard").buttons[c["label"] as? String ?? "Allow"]
                if button.waitForExistence(timeout: timeout) { button.tap(); say("#\(i) alert ok \(named)") }
                else { say("#\(i) alert none \(named)") }
            case "back":
                app.navigationBars.buttons.element(boundBy: 0).tap()
                say("#\(i) back ok")
            case "sleep":
                Thread.sleep(forTimeInterval: c["s"] as? Double ?? 1)
            case "swipe":
                switch c["dir"] as? String ?? "up" {
                case "down": app.swipeDown()
                case "left": app.swipeLeft()
                case "right": app.swipeRight()
                default: app.swipeUp()
                }
                say("#\(i) swipe ok")
            case "home":
                XCUIDevice.shared.press(.home)
                say("#\(i) home ok")
            case "activate":
                app.activate()
                say("#\(i) activate ok")
            case "dump":
                say("#\(i) dump:\n" + app.debugDescription)
            case "shot":
                let name = c["name"] as? String ?? "shot"
                if Self.given != nil {
                    let shot = XCTAttachment(screenshot: XCUIScreen.main.screenshot())
                    shot.name = name
                    shot.lifetime = .keepAlways
                    add(shot)
                } else {
                    try XCUIScreen.main.screenshot().pngRepresentation.write(to: URL(fileURLWithPath: Self.dir + "/" + name + ".png"))
                }
                say("#\(i) shot ok")
            default:
                say("#\(i) unknown op \(op)")
            }
        }
        say("done")
    }
}
