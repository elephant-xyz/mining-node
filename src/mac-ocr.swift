// Mac OCR helper for document extraction. macOS only.
//
// Usage: mac-ocr [--pages 1,2] [--engines vision,livetext] <file> [<file> ...]
//   <file> is a PNG page image or a PDF. For a PDF, --pages selects pages (1-based).
// Prints one JSON object to stdout:
//   {"pages":[{"vision":[[text,left,top,height,width,confidence],...],"livetext":[...]}],
//    "livetext":true|false}
// Boxes are fractions of the page with a top-left origin.
//
// Vision uses the public VNRecognizeTextRequest (accurate, en-US). LiveText uses the private
// VKCImageAnalyzer class, called the same way as the ocrmac Python package. A private class can
// change with a macOS update, so LiveText failures are reported as livetext:false and the caller
// continues with Vision alone.
import AppKit
import Foundation
import ObjectiveC
import PDFKit
import Vision
import VisionKit

typealias Box = [Any]

func fail(_ message: String) -> Never {
  FileHandle.standardError.write((message + "\n").data(using: .utf8)!)
  exit(2)
}

// MARK: - Input

func renderPDF(_ url: URL, pages: [Int]) -> [CGImage] {
  guard let doc = PDFDocument(url: url) else { fail("Cannot open PDF") }
  return pages.compactMap { n in
    guard n >= 1, n <= doc.pageCount, let page = doc.page(at: n - 1) else { return nil }
    let box = page.bounds(for: .mediaBox)
    let scale = 300.0 / 72.0  // 300 dpi, the resolution the extraction was measured at
    let width = Int((box.width * scale).rounded()), height = Int((box.height * scale).rounded())
    guard
      let ctx = CGContext(
        data: nil, width: width, height: height, bitsPerComponent: 8, bytesPerRow: 0,
        space: CGColorSpaceCreateDeviceRGB(),
        bitmapInfo: CGImageAlphaInfo.noneSkipLast.rawValue)
    else { fail("Cannot allocate page") }
    ctx.setFillColor(CGColor(red: 1, green: 1, blue: 1, alpha: 1))
    ctx.fill(CGRect(x: 0, y: 0, width: width, height: height))
    ctx.scaleBy(x: scale, y: scale)
    ctx.translateBy(x: -box.minX, y: -box.minY)
    page.draw(with: .mediaBox, to: ctx)
    return ctx.makeImage()
  }
}

func loadImage(_ url: URL) -> CGImage {
  guard let image = NSImage(contentsOf: url),
    let cg = image.cgImage(forProposedRect: nil, context: nil, hints: nil)
  else { fail("Cannot read image") }
  return cg
}

// MARK: - Vision

func vision(_ image: CGImage) -> [Box] {
  let request = VNRecognizeTextRequest()
  request.recognitionLevel = .accurate
  request.recognitionLanguages = ["en-US"]
  do {
    try VNImageRequestHandler(cgImage: image, options: [:]).perform([request])
  } catch { return [] }
  return (request.results ?? []).compactMap { obs in
    guard let text = obs.topCandidates(1).first?.string else { return nil }
    let b = obs.boundingBox  // bottom-left origin
    return [text, b.minX, 1 - b.minY - b.height, b.height, b.width, Double(obs.confidence)]
  }
}

// MARK: - LiveText (private VKCImageAnalyzer, as ocrmac calls it)

typealias InitWithImage = @convention(c) (AnyObject, Selector, AnyObject, Int) -> AnyObject
typealias ProgressBlock = @convention(block) (Double) -> Void
typealias DoneBlock = @convention(block) (AnyObject?, AnyObject?) -> Void
typealias Process = @convention(c) (AnyObject, Selector, AnyObject, ProgressBlock, DoneBlock) -> Void
typealias RectGetter = @convention(c) (AnyObject, Selector) -> CGRect

func call(_ object: AnyObject, _ name: String) -> AnyObject? {
  let selector = NSSelectorFromString(name)
  guard object.responds(to: selector) else { return nil }
  return object.perform(selector)?.takeUnretainedValue()
}

func rect(_ object: AnyObject, _ name: String) -> CGRect? {
  let selector = NSSelectorFromString(name)
  guard object.responds(to: selector), let imp = (object as? NSObject)?.method(for: selector)
  else { return nil }
  return unsafeBitCast(imp, to: RectGetter.self)(object, selector)
}

// VKCImageAnalyzer lives in a framework the linker drops when no public symbol is used,
// so load it explicitly.
let liveTextLoaded: Bool = {
  for path in [
    "/System/Library/Frameworks/VisionKit.framework/VisionKit",
    "/System/Library/PrivateFrameworks/VisionKitCore.framework/VisionKitCore",
  ] {
    _ = dlopen(path, RTLD_NOW)
  }
  return NSClassFromString("VKCImageAnalyzer") != nil
}()

func note(_ message: String) {
  if ProcessInfo.processInfo.environment["MAC_OCR_DEBUG"] != nil {
    FileHandle.standardError.write(("mac-ocr: " + message + "\n").data(using: .utf8)!)
  }
}

func livetext(_ image: CGImage) -> [Box]? {
  guard liveTextLoaded, let analyzerClass = NSClassFromString("VKCImageAnalyzer") as? NSObject.Type,
    let requestClass = NSClassFromString("VKCImageAnalyzerRequest") as? NSObject.Type
  else { note("LiveText classes not found"); return nil }
  let nsImage = NSImage(cgImage: image, size: NSSize(width: image.width, height: image.height))
  let analyzer = analyzerClass.init()
  let initSelector = NSSelectorFromString("initWithImage:requestType:")
  guard let blank = call(requestClass, "alloc") as? NSObject,
    blank.responds(to: initSelector)
  else { return nil }
  let initImp = blank.method(for: initSelector)
  let request = unsafeBitCast(initImp, to: InitWithImage.self)(blank, initSelector, nsImage, 1)
  _ = (request as? NSObject)?.perform(NSSelectorFromString("setLocales:"), with: ["en-US"])

  var boxes: [Box]? = nil
  var done = false
  let progress: ProgressBlock = { _ in }
  let completion: DoneBlock = { analysis, error in
    defer { done = true; CFRunLoopStop(CFRunLoopGetMain()) }
    guard error == nil, let analysis, let lines = call(analysis, "allLines") as? [AnyObject]
    else { return }
    var out: [Box] = []
    for line in lines {
      for token in (call(line, "children") as? [AnyObject]) ?? [] {
        guard let text = call(token, "string") as? String, let quad = call(token, "quad"),
          let b = rect(quad, "boundingBox")
        else { continue }
        out.append([text, b.minX, b.minY, b.height, b.width, 1.0])  // already top-left origin
      }
    }
    boxes = out
  }
  let processSelector = NSSelectorFromString("processRequest:progressHandler:completionHandler:")
  guard analyzer.responds(to: processSelector) else { return nil }
  let processImp = analyzer.method(for: processSelector)
  unsafeBitCast(processImp, to: Process.self)(analyzer, processSelector, request, progress, completion)
  let deadline = Date().addingTimeInterval(60)
  while !done && Date() < deadline {
    _ = CFRunLoopRunInMode(.defaultMode, 1.0, false)
  }
  return boxes
}

// MARK: - Main

var pages: [Int] = [1, 2]
var engines: Set<String> = ["vision", "livetext"]
var files: [URL] = []
var args = CommandLine.arguments.dropFirst().makeIterator()
while let arg = args.next() {
  switch arg {
  case "--pages":
    guard let value = args.next() else { fail("--pages needs a value") }
    pages = value.split(separator: ",").compactMap { Int($0) }
  case "--engines":
    guard let value = args.next() else { fail("--engines needs a value") }
    engines = Set(value.split(separator: ",").map(String.init))
  default:
    files.append(URL(fileURLWithPath: arg))
  }
}
if files.isEmpty { fail("usage: mac-ocr [--pages 1,2] [--engines vision,livetext] <file>...") }

var images: [CGImage] = []
for url in files {
  if url.pathExtension.lowercased() == "pdf" {
    images += renderPDF(url, pages: pages)
  } else {
    images.append(loadImage(url))
  }
}

// Vision runs on background threads, every page at once, while LiveText (which needs the main
// run loop) reads the pages in turn on the main thread: a document costs about the slower
// engine, not the sum. The output is the same as reading each page with both in turn: a page's
// LiveText is present up to the first page where LiveText fails, then livetext:false.
final class Slots<T> {
  private var items: [T?]
  private let lock = NSLock()
  init(_ count: Int) { items = Array(repeating: nil, count: count) }
  subscript(i: Int) -> T? {
    get { lock.lock(); defer { lock.unlock() }; return items[i] }
    set { lock.lock(); items[i] = newValue; lock.unlock() }
  }
}
let visionPages = Slots<[Box]>(images.count)
let visionDone = DispatchGroup()
if engines.contains("vision") {
  for (i, image) in images.enumerated() {
    DispatchQueue.global(qos: .userInitiated).async(group: visionDone) {
      visionPages[i] = vision(image)
    }
  }
}
var liveOK = engines.contains("livetext")
var livePages: [[Box]?] = Array(repeating: nil, count: images.count)
if liveOK {
  for (i, image) in images.enumerated() {
    guard let boxes = livetext(image) else { liveOK = false; break }
    livePages[i] = boxes
  }
}
visionDone.wait()
var result: [[String: Any]] = []
for i in images.indices {
  var page: [String: Any] = [:]
  if engines.contains("vision") { page["vision"] = visionPages[i] ?? [] }
  if let boxes = livePages[i] { page["livetext"] = boxes }
  result.append(page)
}
let json = try JSONSerialization.data(withJSONObject: ["pages": result, "livetext": liveOK])
FileHandle.standardOutput.write(json)
