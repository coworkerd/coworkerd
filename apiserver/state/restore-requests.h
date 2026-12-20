#pragma once

#include "bucket-restore.h"
#include "namespace-requests.h"
#include "state/record-json.h"

#include <charconv>

namespace coworkerd::control {
namespace timeTravel {

using Fields = std::map<std::string, std::string>;

inline Fields fields(const std::string& body) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  KJ_REQUIRE(state::decodeRecordJson(body, root).has_value(), "invalid restore record");
  Fields result;
  for (auto member: root.asReader().getObject()) {
    KJ_REQUIRE(member.getValue().isString(), "expected restore string");
    auto name = member.getName();
    auto value = member.getValue().getString();
    KJ_REQUIRE(result.emplace(std::string(name.begin(), name.size()),
        std::string(value.begin(), value.size())).second, "duplicate restore field");
  }
  return result;
}

inline uint64_t number(std::string_view text) {
  uint64_t value;
  auto end = text.data() + text.size();
  auto result = std::from_chars(text.data(), end, value);
  KJ_REQUIRE(result.ec == std::errc() && result.ptr == end, "expected unsigned decimal");
  return value;
}

inline int64_t time(std::string_view text) {
  auto value = number(text);
  KJ_REQUIRE(value <= INT64_MAX, "invalid restore time");
  return static_cast<int64_t>(value);
}

inline data::Database root(const std::string& id) {
  return {{id, state::databaseRootId(id)}, 0};
}

inline state::RestorePosition position(const data::Bookmark& point) {
  return {point.database.object.objectId, point.database.number, point.through, point.checksum, point.imageSha256};
}

inline data::Bookmark bookmark(const std::string& source, std::string_view through,
    std::string_view checksum, std::string digest) {
  data::Bookmark point{root(source), number(through), number(checksum), std::move(digest)};
  KJ_REQUIRE(point.through && (point.checksum >> 63) && point.hasImageDigest(), "invalid D1 point");
  return point;
}

inline RestorePoint selector(const Fields& input, const std::string& source) {
  if (input.contains("timestamp")) return time(input.at("timestamp"));
  KJ_REQUIRE(input.contains("bookmark"), "expected a restore selector");
  std::string_view token = input.at("bookmark");
  auto prefix = "cwk2_" + source + ".";
  KJ_REQUIRE(token.starts_with(prefix), "wrong bookmark source");
  token.remove_prefix(prefix.size());
  auto first = token.find('.');
  KJ_REQUIRE(first != token.npos, "missing checksum");
  auto next = token.find('.', first + 1);
  KJ_REQUIRE(next != token.npos, "missing image digest");
  auto point = bookmark(source, token.substr(0, first), token.substr(first + 1, next - first - 1),
      std::string(token.substr(next + 1)));
  KJ_REQUIRE(databaseBookmark(source, position(point)) == input.at("bookmark"), "noncanonical bookmark");
  return point;
}

inline std::string selectionBody(const RestorePoint& selected) {
  if (auto at = std::get_if<int64_t>(&selected))
    return R"({"timestamp":)" + json::quote(std::to_string(*at)) + "}";
  const auto& point = std::get<data::Bookmark>(selected);
  return R"({"through":)" + json::quote(std::to_string(point.through)) +
      R"(,"checksum":)" + json::quote(std::to_string(point.checksum)) +
      R"(,"imageSha256":)" + json::quote(point.imageSha256) + "}";
}

struct Selection {
  data::Bookmark point;
  int64_t written;
};

inline Selection selection(const std::string& source, const RestorePoint& requested, const std::string& body) {
  auto reply = fields(body);
  KJ_REQUIRE(reply["namespaceId"] == source, "wrong restore source");
  auto point = bookmark(source, reply["through"], reply["checksum"], reply["imageSha256"]);
  auto written = time(reply["writtenAtUnixMs"]);
  if (auto at = std::get_if<int64_t>(&requested)) {
    KJ_REQUIRE(written <= *at, "restore point after requested time");
  } else {
    KJ_REQUIRE(point == std::get<data::Bookmark>(requested), "different restore point");
  }
  return {std::move(point), written};
}

inline ApiAnswer missing() {
  return ApiAnswer::error(404, "RESTORE_POINT_NOT_FOUND", "no retained point for this selector");
}

}  // namespace timeTravel

// A missing reply value means a complete selection found no eligible point.
// A transport failure never authorizes a new selection or destination.
template <typename Objects>
class RestoreRequests {
public:
  using Post = std::function<kj::Promise<std::optional<std::string>>(std::string, std::string)>;
  RestoreRequests(BucketWriter<Objects>& writer, Post post): writer(writer), post(std::move(post)) {}

  kj::Promise<ApiAnswer> handle(Caller caller, std::string tenant, std::string sourceName,
      std::string query, std::optional<std::string> body) {
    using namespace timeTravel;
    if (!writer.servesApi() || !caller.mayAct(tenant) || (body && tenant == DEFAULT_TENANT))
      co_return ApiAnswer::error(403, "FORBIDDEN", "cannot access this database");
    if (!state::validTenantId(tenant) || !apiName(sourceName))
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid database target");
    Fields input;
    auto invalid = [] { return ApiAnswer::error(400, "INVALID_REQUEST", "invalid time travel request"); };
    try {
      if (body) {
        input = fields(*body);
        if (!query.empty() || input.size() != 3 || !input.contains("name") || !apiName(input.at("name")) ||
            !input.contains("operationId") || !state::validRestoreOperationId(input.at("operationId")))
          co_return invalid();
      } else if (!query.empty()) {
        auto equals = query.find('=');
        if (equals == query.npos || query.contains('&')) co_return invalid();
        input.emplace(query.substr(0, equals), query.substr(equals + 1));
      }
    } catch (const kj::Exception&) {
      co_return invalid();
    }
    try {
      auto head = co_await writer.read(tenant);
      if (!head) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
      if (head->status != "active") failConflict("tenant is not active");
      auto source = head->databases.find(sourceName);
      if (source == head->databases.end() || source->second.status != "active")
        co_return ApiAnswer::error(404, "NOT_FOUND", "no such database");
      const auto& db = source->second;
      RestorePoint requested = INT64_MAX;
      try {
        if (!input.empty()) requested = selector(input, db.id);
      } catch (const kj::Exception&) {
        co_return invalid();
      }
      requireStorage(co_await writer.activeNamespace(tenant, db, state::NamespaceRegistration::DATABASE),
          "source registration unavailable");
      if (body) co_return co_await restore(caller, *head, sourceName, db, input, requested);
      if (auto at = std::get_if<int64_t>(&requested);
          at && db.restoredAtUnixMs && uint64_t(*at) < *db.restoredAtUnixMs) co_return missing();
      auto selected = co_await select(tenant, sourceName, db.id, requested);
      if (!selected) co_return missing();
      auto& point = selected->point;
      co_return ApiAnswer::ok(R"({"database":)" + json::quote(sourceName) +
          R"(,"point":{"revision":)" + json::quote(std::to_string(point.through)) +
          R"(,"writtenAtUnixMs":)" + json::quote(std::to_string(selected->written)) +
          R"(,"bookmark":)" + json::quote(databaseBookmark(db.id, position(point))) + "}}");
    } catch (const kj::Exception& error) {
      co_return tenantRequest::failure(error);
    }
  }

private:
  BucketWriter<Objects>& writer;
  Post post;

  kj::Promise<std::optional<timeTravel::Selection>> select(const std::string& tenant, const std::string& name,
      const std::string& source, const RestorePoint& requested) {
    auto body = co_await post("/__coworkerd/databases/" + tenant + "/" + name + "/" + source +
        "/restore-point", timeTravel::selectionBody(requested));
    if (!body) co_return std::nullopt;
    co_return timeTravel::selection(source, requested, *body);
  }

  kj::Promise<ApiAnswer> restore(Caller caller, const state::Manifest& head, const std::string& sourceName,
      const state::DatabaseEntry& source, const timeTravel::Fields& input, const RestorePoint& requested) {
    const auto& tenant = head.tenantId;
    const auto& name = input.at("name");
    const auto& operation = input.at("operationId");
    RestoreTarget target{name, {}, {operation, source.id, {}, {}}};
    if (auto at = std::get_if<int64_t>(&requested)) {
      target.intent.requested = *at;
    } else {
      target.intent.requested = timeTravel::position(std::get<data::Bookmark>(requested));
    }
    size_t count = head.databases.size();
    for (const auto& [worker, entry]: head.workers) count += entry.namespaces.size();
    for (const auto& [dbName, db]: head.databases) {
      const auto& bound = db.restore ? db.restore : db.restoreReceipt;
      if (dbName != name && (!bound || bound->operationId != operation)) continue;
      if (dbName != name || !bound || bound->operationId != operation ||
          bound->sourceNamespaceId != source.id || bound->requested != target.intent.requested)
        failConflict("restore name or operation already used");
      target.id = db.id;
      target.intent = *bound;
      if (db.restoreReceipt)
        co_return co_await readRestoreProgress(writer, caller, tenant, operation, &target);
      break;
    }
    if (target.id.empty()) {
      if (count >= head.quotas.durableObjectNamespaces)
        co_return ApiAnswer::error(422, "QUOTA_EXCEEDED", "no available database namespace");
      if (auto at = std::get_if<int64_t>(&requested);
          at && source.restoredAtUnixMs && uint64_t(*at) < *source.restoredAtUnixMs)
        co_return timeTravel::missing();
    }

    co_await writer.storage.checkWriter();
    if (target.id.empty()) {
      auto& reader = writer.reader.names;
      RestoreReservations reservations(reader.tenants, reader, [this](std::string id,
          ConditionalEdit edit, std::optional<Publication>& attempt) -> kj::Promise<CommitResult> {
        auto stream = co_await writer.take();
        auto result = co_await stream->names.tenants.commit(std::move(id), std::move(edit), attempt);
        writer.recycle(kj::mv(stream));
        co_return std::move(result);
      });
      bool missing = false;
      try {
        RestoreOperation call{tenant, name, operation, timeTravel::root(source.id), requested};
        auto binding = co_await reservations.reserve(std::move(call),
            [&](data::Database db, RestorePoint point) -> kj::Promise<std::optional<data::RestoreRequest>> {
          auto selected = co_await select(tenant, sourceName, db.object.namespaceId, point);
          missing = !selected;
          if (missing) co_return std::nullopt;
          co_return data::RestoreRequest{db.object.namespaceId, std::move(point), std::move(selected->point)};
        });
        target.id = binding.reservation.target.object.namespaceId;
        target.intent.resolved = timeTravel::position(binding.reservation.resolved);
      } catch (const kj::Exception& error) {
        if (missing && !isStorageFailure(error) && !isWriteConflict(error)) co_return timeTravel::missing();
        throw;
      }
    }
    // A retry is pinned to the existing reservation. Never select again,
    // even when the original timestamp now resolves to a later commit.
    auto current = co_await writer.read(tenant);
    KJ_REQUIRE(current.has_value(), "missing restore tenant");
    auto destination = current->databases.find(name);
    if (current->status != "active" || destination == current->databases.end() ||
        destination->second.id != target.id) failConflict("restore destination changed");
    const auto& db = destination->second;
    if (db.restoreReceipt != target.intent) {
      if (db.status != "restoring" || db.restore != target.intent) failConflict("restore reservation changed");
      requireStorage(co_await writer.activeNamespace(tenant, db, state::NamespaceRegistration::DATABASE),
          "restore registration unavailable");
      try {
        auto reply = co_await post("/__coworkerd/databases/" + tenant + "/" + name + "/" +
            target.id + "/restore/" + operation, {});
        KJ_REQUIRE(reply.has_value(), "missing restore copy response");
        auto fields = timeTravel::fields(*reply);
        auto first = timeTravel::time(fields["firstFileUnixMs"]);
        KJ_REQUIRE(first > 0 && fields["namespaceId"] == target.id && fields["operationId"] == operation,
            "unconfirmed destination snapshot");
        // Neither node RPC needs a stream. Leave this scope (including
        // on a failed notice) before progress may publish the receipt.
        auto stream = co_await writer.take();
        BucketRestore activation(stream->names.tenants, stream->names, {});
        co_await activation.activate(tenant, name, target.id, target.intent, first);
        writer.recycle(kj::mv(stream));
      } catch (const kj::Exception&) {
        // Only a fresh matching receipt can establish completion.
      }
    }
    writer.requireReady();
    co_return co_await readRestoreProgress(writer, caller, tenant, operation, &target);
  }
};

}  // namespace coworkerd::control
