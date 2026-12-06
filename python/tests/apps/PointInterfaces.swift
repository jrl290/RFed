// PointInterfaces.swift
//
// Points the store of a Retichat iOS app that has been in use at a test network: every
// enabled interface row is switched off and one enabled row is added, to the host and port
// given. With the store's path alone it lists the rows and changes nothing.
//
// tests/apps/ipad.sh runs it on a copy of the store taken from a device while the app is
// stopped, and copies the store back; the backup it took first puts the device's store back
// as it was afterwards. SeedInterfaces.swift makes a new store for a simulator instead.
//
// It is compiled as SeedInterfaces.swift is, with the Models.swift of the build on the device
// (and Bridge/LxmfFields.swift), so that the store opens on the same model and nothing in it
// is migrated:
//
//   A=<Retichat-ios at the device's commit>/Retichat
//   swiftc -parse-as-library -o point-interfaces $A/Models/Models.swift $A/Bridge/LxmfFields.swift PointInterfaces.swift
//   point-interfaces <store> [<row name> <host> <port>]
//
// The model list is the one RetichatApp's ModelContainer has (Retichat-ios a1f27ed and
// e7145aa: 15 entities).

import Foundation
import SwiftData

@main
enum PointInterfaces {
    @MainActor
    static func main() throws {
        let arguments = CommandLine.arguments
        guard arguments.count == 2 || (arguments.count == 5 && Int(arguments[4]) != nil) else {
            print("usage: point-interfaces <store> [<row name> <host> <port>]")
            exit(2)
        }
        let url = URL(fileURLWithPath: arguments[1])
        guard FileManager.default.fileExists(atPath: url.path) else {
            print("\(url.path) is not there: this tool changes a store the app has made")
            exit(1)
        }
        let container = try ModelContainer(
            for: ContactEntity.self, ChatEntity.self, MessageEntity.self, AttachmentEntity.self,
            GroupMemberEntity.self, InterfaceConfigEntity.self, ChannelEntity.self,
            ChannelMessageEntity.self, ChannelSenderEntity.self, ChannelNameStateEntity.self,
            ChannelMembershipEntity.self, DistroOutboxEntity.self, GroupStatusCopyEntity.self,
            GroupHeldEntity.self, GroupHeldArrivalEntity.self,
            configurations: ModelConfiguration(url: url))
        let context = container.mainContext
        let before = try context.fetch(FetchDescriptor<InterfaceConfigEntity>())
        for row in before {
            print("row: type=\(row.type) name=\(row.name) target=\(row.targetHost):\(row.targetPort) enabled=\(row.enabled)")
        }
        guard arguments.count == 5, let port = Int(arguments[4]) else { return }
        for row in before where row.enabled {
            row.enabled = false
            print("switched off: \(row.name)")
        }
        context.insert(InterfaceConfigEntity(type: "TCPClient", name: arguments[2], targetHost: arguments[3],
                                             targetPort: port, enabled: true))
        try context.save()
        for row in try context.fetch(FetchDescriptor<InterfaceConfigEntity>()) {
            print("now: type=\(row.type) name=\(row.name) target=\(row.targetHost):\(row.targetPort) enabled=\(row.enabled)")
        }
    }
}
