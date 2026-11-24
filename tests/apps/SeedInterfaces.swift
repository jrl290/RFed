// SeedInterfaces.swift
//
// Writes the store of the Retichat iOS app with one interface row, before the
// app's first start on a simulator made for a test. An app of today that starts
// with no enabled row joins public Reticulum hubs, and through them production's
// RFed node. With this row there (and "Default TCP" switched off in its
// preferences, which tests/apps/ios.sh writes) it starts with the test network
// alone.
//
// It is compiled with the app's own Models.swift, of the commit under test
// (and Bridge/LxmfFields.swift, where a constant that Models.swift names is
// defined), and nothing of the app is changed:
//
//   A=<Retichat-ios>/Retichat
//   swiftc -parse-as-library -o seed-interfaces $A/Models/Models.swift $A/Bridge/LxmfFields.swift SeedInterfaces.swift
//   seed-interfaces <store> <row name> <host> <port>
//
// The model list is the one RetichatApp's ModelContainer has at that commit
// (Retichat-ios e7145aa: 15 entities). The store is the file the app opens:
// `Library/Application Support/default.store` in its app group's folder.

import Foundation
import SwiftData

@main
enum SeedInterfaces {
    @MainActor
    static func main() throws {
        let arguments = CommandLine.arguments
        guard arguments.count == 5, let port = Int(arguments[4]) else {
            print("usage: seed-interfaces <store> <row name> <host> <port>")
            exit(2)
        }
        let url = URL(fileURLWithPath: arguments[1])
        guard !FileManager.default.fileExists(atPath: url.path) else {
            print("\(url.path) is there already: this tool only makes a new store")
            exit(1)
        }
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        let container = try ModelContainer(
            for: ContactEntity.self, ChatEntity.self, MessageEntity.self, AttachmentEntity.self,
            GroupMemberEntity.self, InterfaceConfigEntity.self, ChannelEntity.self,
            ChannelMessageEntity.self, ChannelSenderEntity.self, ChannelNameStateEntity.self,
            ChannelMembershipEntity.self, DistroOutboxEntity.self, GroupStatusCopyEntity.self,
            GroupHeldEntity.self, GroupHeldArrivalEntity.self,
            configurations: ModelConfiguration(url: url))
        let context = container.mainContext
        context.insert(InterfaceConfigEntity(type: "TCPClient", name: arguments[2], targetHost: arguments[3],
                                             targetPort: port, enabled: true))
        try context.save()
        for row in try context.fetch(FetchDescriptor<InterfaceConfigEntity>()) {
            print("row: type=\(row.type) name=\(row.name) target=\(row.targetHost):\(row.targetPort) enabled=\(row.enabled)")
        }
    }
}
