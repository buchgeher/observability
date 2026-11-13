<?php
use App\Http\Controllers\InventoryController;
use Illuminate\Support\Facades\Route;

Route::get('/health', fn() => response()->json(['status' => 'ok', 'service' => 'inventory-service']));
Route::post('/inventory/check', [InventoryController::class, 'check']);
Route::post('/inventory/{item}/restock', [InventoryController::class, 'restock']);
Route::put('/inventory/{item}/stock', [InventoryController::class, 'setStock']);
Route::get('/inventory/{item}', [InventoryController::class, 'stockLevel']);
