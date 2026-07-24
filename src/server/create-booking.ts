import type { Selectable } from "kysely";
import type { AppDatabase, BookingTable } from "../db";
import { jsonError } from "../errors";

interface CreateBookingBody {
  userId?: unknown;
  slotId?: unknown;
  idempotencyKey?: unknown;
}

type Booking = Selectable<BookingTable>;

// Format dữ liệu từ DB (snake_case) sang API Response chuẩn (camelCase).
function serializeBooking(row: Booking) {
  return {
    id: row.id,
    userId: row.user_id,
    slotId: row.slot_id,
    status: row.status,
  };
}

// Đọc và chuyển đổi payload JSON từ HTTP Request một cách an toàn.
async function readBody(request: Request): Promise<CreateBookingBody | null> {
  try {
    return (await request.json()) as CreateBookingBody;
  } catch {
    return null;
  }
}

// Hàm handler chính xử lý yêu cầu đặt chỗ và kiểm soát giao dịch dữ liệu.
export async function handleCreateBookingRequest(
  request: Request,
  db: AppDatabase,
): Promise<Response> {
  const body = await readBody(request);
  const { userId, slotId, idempotencyKey } = body ?? {};

  // Kiểm tra định dạng dữ liệu đầu vào bằng CPU trước khi chạm vào Database.
  if (
    !Number.isInteger(userId) ||
    !Number.isInteger(slotId) ||
    typeof idempotencyKey !== "string" ||
    idempotencyKey.trim().length === 0
  ) {
    return jsonError(
      400,
      "VALIDATION_ERROR",
      "userId, slotId and idempotencyKey are required",
    );
  }

  // Ép kiểu dữ liệu tường minh để đảm bảo Type-safety tuyệt đối cho Kysely.
  const safeUserId = userId as number;
  const safeSlotId = slotId as number;
  const safeIdempotencyKey = idempotencyKey as string;

  try {
    // Khởi tạo một Database Transaction duy nhất để thực hiện chuỗi hành động nguyên tử.
    const result = await db.transaction().execute(async (trx) => {
      // Xác thực xem người dùng có tồn tại hợp lệ trong hệ thống hay không.
      const user = await trx
        .selectFrom("users")
        .select("id")
        .where("id", "=", safeUserId)
        .executeTakeFirst();

      if (!user) {
        throw new Error("USER_NOT_FOUND");
      }

      // Đọc thông tin của slot đặt chỗ để chuẩn bị kiểm tra số lượng.
      const slot = await trx
        .selectFrom("slots")
        .select(["id", "remaining"])
        .where("id", "=", safeSlotId)
        .executeTakeFirst();

      if (!slot) {
        throw new Error("SLOT_NOT_FOUND");
      }

      // Đóng vai trò màng lọc nghiệp vụ để từ chối nếu lịch trình đã hết chỗ.
      if (slot.remaining <= 0) {
        throw new Error("SLOT_FULL");
      }

      // Kiểm tra chủ động để tránh lỗi trùng lặp cặp user_id và slot_id.
      const existingUserBooking = await trx
        .selectFrom("bookings")
        .select("id")
        .where("user_id", "=", safeUserId)
        .where("slot_id", "=", safeSlotId)
        .executeTakeFirst();

      if (existingUserBooking) {
        throw new Error("DUPLICATE_BOOKING");
      }

      // Thực hiện INSERT nguyên tử kết hợp kiểm tra trùng khóa Idempotency vật lý.
      const booking = await trx
        .insertInto("bookings")
        .values({
          user_id: safeUserId,
          slot_id: safeSlotId,
          idempotency_key: safeIdempotencyKey,
        })
        .onConflict((oc) => oc.column("idempotency_key").doNothing())
        .returningAll()
        .executeTakeFirst();

      // Giải quyết lỗi TOCTOU: Nếu bị trùng key, dùng kết nối sạch này lấy dữ liệu cũ để Replay.
      if (!booking) {
        const historicalBooking = await trx
          .selectFrom("bookings")
          .selectAll()
          .where("idempotency_key", "=", safeIdempotencyKey)
          .executeTakeFirstOrThrow();

        return {
          isIdempotentReplay: true,
          response: Response.json(serializeBooking(historicalBooking), {
            status: 200,
          }),
        };
      }

      // Cập nhật giảm số lượng chỗ trống sau khi đã tạo booking mới thành công.
      await trx
        .updateTable("slots")
        .set(({ eb }) => ({
          remaining: eb("remaining", "-", 1),
        }))
        .where("id", "=", safeSlotId)
        .execute();

      return {
        isIdempotentReplay: false,
        response: Response.json(serializeBooking(booking), { status: 201 }),
      };
    });

    return result.response;
  } catch (error: any) {
    // Chuyển đổi mã lỗi hệ thống nội bộ thành HTTP Status nghiệp vụ nhất quán.
    if (error.message === "USER_NOT_FOUND") {
      return jsonError(404, "USER_NOT_FOUND", "User was not found");
    }
    if (error.message === "SLOT_NOT_FOUND") {
      return jsonError(404, "SLOT_NOT_FOUND", "Slot was not found");
    }
    if (error.message === "SLOT_FULL") {
      return jsonError(409, "SLOT_FULL", "Slot is fully booked");
    }
    if (error.message === "DUPLICATE_BOOKING") {
      return jsonError(
        409,
        "DUPLICATE_BOOKING",
        "This user has already booked this slot",
      );
    }

    // Chốt chặn cuối cùng ngăn chặn lỗi Unique của Database biến thành lỗi 500 bừa bãi.
    if (
      error.code === "SQLITE_CONSTRAINT_UNIQUE" ||
      error.message?.includes("UNIQUE constraint failed")
    ) {
      return jsonError(
        409,
        "DUPLICATE_BOOKING",
        "This user has already booked this slot",
      );
    }

    // Điểm ghi nhận log cho các lỗi hạ tầng nghiêm trọng không lường trước.
    console.error("Critical booking transaction failure:", error);
    return jsonError(500, "INTERNAL_ERROR", "Unexpected booking error");
  }
}
