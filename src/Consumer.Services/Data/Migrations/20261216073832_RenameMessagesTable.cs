using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Consumer.Services.Data.Migrations
{
    /// <inheritdoc />
    public partial class RenameMessagesTable : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropPrimaryKey(
                name: "PK_Messages",
                table: "Messages");

            migrationBuilder.RenameTable(
                name: "Messages",
                newName: "KafkaMessages");

            migrationBuilder.RenameIndex(
                name: "IX_Messages_Topic_Partition_Offset",
                table: "KafkaMessages",
                newName: "IX_KafkaMessages_Topic_Partition_Offset");

            migrationBuilder.RenameIndex(
                name: "IX_Messages_MessageId",
                table: "KafkaMessages",
                newName: "IX_KafkaMessages_MessageId");

            migrationBuilder.AddPrimaryKey(
                name: "PK_KafkaMessages",
                table: "KafkaMessages",
                column: "Id");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropPrimaryKey(
                name: "PK_KafkaMessages",
                table: "KafkaMessages");

            migrationBuilder.RenameTable(
                name: "KafkaMessages",
                newName: "Messages");

            migrationBuilder.RenameIndex(
                name: "IX_KafkaMessages_Topic_Partition_Offset",
                table: "Messages",
                newName: "IX_Messages_Topic_Partition_Offset");

            migrationBuilder.RenameIndex(
                name: "IX_KafkaMessages_MessageId",
                table: "Messages",
                newName: "IX_Messages_MessageId");

            migrationBuilder.AddPrimaryKey(
                name: "PK_Messages",
                table: "Messages",
                column: "Id");
        }
    }
}
